package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

// Client API keys are dashboard-issued credentials that only unlock the :18890 data plane.
// They are persisted as SHA-256 digests plus a short display preview; the plaintext is
// returned exactly once at creation time and never stored or logged.

const (
	ClientKeyPrefix       = "agy-ck-"
	ClientKeyScopeGlobal  = "global"
	ClientKeyScopeGroup   = "group"
	ClientKeyScopeAccount = "account"
	clientKeyRandomBytes  = 32
	clientKeyMaxNameRunes = 64
	clientKeyMaxNoteRunes = 512
	clientKeyMaxCount     = 512
)

// ClientAPIKey is the persisted (secret-free) record of a dashboard-issued client key.
type ClientAPIKey struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Notes         string    `json:"notes,omitempty"`
	Hash          string    `json:"hash"`
	Preview       string    `json:"preview"`
	Scope         string    `json:"scope"`
	ScopeID       string    `json:"scopeId,omitempty"`
	AllowedModels []string  `json:"allowedModels,omitempty"`
	Enabled       bool      `json:"enabled"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// AllowsModel mirrors AccountGroup.AllowsModel: empty list or "*" means unrestricted.
func (k ClientAPIKey) AllowsModel(canonicalModelID string) bool {
	if canonicalModelID == "" || len(k.AllowedModels) == 0 {
		return true
	}
	for _, m := range k.AllowedModels {
		if m == "*" || strings.EqualFold(strings.TrimSpace(m), canonicalModelID) {
			return true
		}
	}
	return false
}

// PublicView is the only representation handed to the dashboard (no hash, no plaintext).
func (k ClientAPIKey) PublicView(lastUsed time.Time) map[string]any {
	v := map[string]any{
		"id":            k.ID,
		"name":          k.Name,
		"notes":         k.Notes,
		"preview":       k.Preview,
		"scope":         k.Scope,
		"scopeId":       k.ScopeID,
		"allowedModels": append([]string{}, k.AllowedModels...),
		"enabled":       k.Enabled,
		"createdAt":     k.CreatedAt.UTC().Format(time.RFC3339),
		"updatedAt":     k.UpdatedAt.UTC().Format(time.RFC3339),
	}
	if !lastUsed.IsZero() {
		v["lastUsedAt"] = lastUsed.UTC().Format(time.RFC3339)
	}
	return v
}

type clientKeysFileSchema struct {
	Version int            `json:"version"`
	Keys    []ClientAPIKey `json:"keys"`
}

type clientKeyEntry struct {
	key          ClientAPIKey
	digest       [sha256.Size]byte
	lastUsedUnix *atomic.Int64
}

func (e *clientKeyEntry) touchLastUsed(nowUnix int64) {
	if e == nil || e.lastUsedUnix == nil {
		return
	}
	prev := e.lastUsedUnix.Load()
	if nowUnix <= prev {
		return
	}
	e.lastUsedUnix.CompareAndSwap(prev, nowUnix)
}

type clientKeySnapshot struct {
	cfgPtr         *gwcfg.Snapshot
	clientKeysFile string
	accountsFile   string
	cfgStateDB     string
	gatewayStateDB string
	path           string
	loaded         bool
	loadErr        error
	keys           []ClientAPIKey
	byHash         map[[sha256.Size]byte]*clientKeyEntry
	byID           map[string]*clientKeyEntry
}

// ClientKeyStore holds dashboard-issued client keys backed by an immutable atomic snapshot
// indexed by [32]byte SHA-256 digest for lock-free hot-path lookups.
type ClientKeyStore struct {
	snap    atomic.Pointer[clientKeySnapshot]
	mu      sync.Mutex
	path    string
	loaded  bool
	loadErr error
	keys    []ClientAPIKey
}

var GlobalClientKeys = &ClientKeyStore{}

func resolveClientKeysFilePath() string {
	if v := gwcfg.Current().ClientKeysFile; v != "" {
		return v
	}
	_, base := resolveAccountsFilePath()
	return filepath.Join(base, "client_keys.json")
}

func clientKeyDigest(plain string) string {
	sum := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(sum[:])
}

func parseClientKeyHexDigest(hashHex string) ([sha256.Size]byte, bool) {
	var out [sha256.Size]byte
	if len(hashHex) != sha256.Size*2 {
		return out, false
	}
	n, err := hex.Decode(out[:], []byte(hashHex))
	if err != nil || n != sha256.Size {
		return out, false
	}
	return out, true
}

func cloneClientAPIKey(k ClientAPIKey) ClientAPIKey {
	if len(k.AllowedModels) > 0 {
		k.AllowedModels = append([]string(nil), k.AllowedModels...)
	}
	return k
}

func looksLikeClientKey(candidate string) bool {
	return strings.HasPrefix(candidate, ClientKeyPrefix) && len(candidate) > len(ClientKeyPrefix)+16
}

func clientKeyPreview(plain string) string {
	if len(plain) <= len(ClientKeyPrefix)+8 {
		return ClientKeyPrefix + "…"
	}
	return plain[:len(ClientKeyPrefix)+4] + "…" + plain[len(plain)-4:]
}

func generateClientKeyPlaintext() (string, error) {
	buf := make([]byte, clientKeyRandomBytes)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return "", err
	}
	return ClientKeyPrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

func (s *ClientKeyStore) publishSnapshotLocked(cfg *gwcfg.Snapshot, stateDB string, preserveLastUsed bool) *clientKeySnapshot {
	var prevByID map[string]*clientKeyEntry
	if preserveLastUsed {
		if prev := s.snap.Load(); prev != nil {
			prevByID = prev.byID
		}
	}
	keysCopy := make([]ClientAPIKey, len(s.keys))
	byHash := make(map[[sha256.Size]byte]*clientKeyEntry, len(s.keys))
	byID := make(map[string]*clientKeyEntry, len(s.keys))
	for i, k := range s.keys {
		kc := cloneClientAPIKey(k)
		keysCopy[i] = kc
		var lu *atomic.Int64
		if prevByID != nil {
			if pe, ok := prevByID[kc.ID]; ok && pe != nil && pe.lastUsedUnix != nil {
				lu = pe.lastUsedUnix
			}
		}
		if lu == nil {
			lu = &atomic.Int64{}
		}
		digest, ok := parseClientKeyHexDigest(kc.Hash)
		entry := &clientKeyEntry{
			key:          kc,
			digest:       digest,
			lastUsedUnix: lu,
		}
		if ok {
			byHash[digest] = entry
		}
		byID[kc.ID] = entry
	}
	snap := &clientKeySnapshot{
		cfgPtr:         cfg,
		clientKeysFile: cfg.ClientKeysFile,
		accountsFile:   cfg.AccountsFile,
		cfgStateDB:     cfg.GatewayStateDB,
		gatewayStateDB: stateDB,
		path:           s.path,
		loaded:         s.loaded,
		loadErr:        s.loadErr,
		keys:           keysCopy,
		byHash:         byHash,
		byID:           byID,
	}
	s.snap.Store(snap)
	return snap
}

func (s *ClientKeyStore) ensureLoadedLocked(cfg *gwcfg.Snapshot, stateDB string) *clientKeySnapshot {
	p := resolveClientKeysFilePath()
	if s.loaded && s.path == p {
		if cur := s.snap.Load(); cur != nil && cur.loaded && cur.path == p &&
			cur.clientKeysFile == cfg.ClientKeysFile && cur.accountsFile == cfg.AccountsFile &&
			cur.cfgStateDB == cfg.GatewayStateDB && cur.gatewayStateDB == stateDB {
			return cur
		}
		return s.publishSnapshotLocked(cfg, stateDB, true)
	}
	s.path = p
	s.loaded = true
	s.loadErr = nil
	s.keys = nil
	fi, err := os.Lstat(p)
	if err != nil {
		if !os.IsNotExist(err) {
			s.loadErr = errors.New("client key store is unreadable")
		}
		return s.publishSnapshotLocked(cfg, stateDB, false)
	}
	if fi.Mode()&os.ModeSymlink != 0 || !fi.Mode().IsRegular() {
		s.loadErr = errors.New("client key store must be a regular non-symlink file")
		return s.publishSnapshotLocked(cfg, stateDB, false)
	}
	b, err := os.ReadFile(p)
	if err != nil {
		s.loadErr = errors.New("client key store is unreadable")
		return s.publishSnapshotLocked(cfg, stateDB, false)
	}
	var f clientKeysFileSchema
	if err := json.Unmarshal(b, &f); err != nil {
		s.loadErr = errors.New("client key store is malformed")
		return s.publishSnapshotLocked(cfg, stateDB, false)
	}
	seenHash := make(map[[sha256.Size]byte]struct{}, len(f.Keys))
	for _, k := range f.Keys {
		k.Hash = strings.ToLower(strings.TrimSpace(k.Hash))
		digest, ok := parseClientKeyHexDigest(k.Hash)
		if !ok || k.ID == "" {
			continue
		}
		if _, dup := seenHash[digest]; dup {
			continue
		}
		seenHash[digest] = struct{}{}
		k.Scope, k.ScopeID = normalizeClientKeyScope(k.Scope, k.ScopeID)
		if len(k.AllowedModels) > 0 {
			k.AllowedModels = normalizeCanonicalModelList(k.AllowedModels)
		}
		s.keys = append(s.keys, k)
	}
	return s.publishSnapshotLocked(cfg, stateDB, false)
}

// loadSnapshot returns the current immutable snapshot with zero mutex locks on the hot path.
// Child account workers never honour client keys: the parent authenticates and forwards over loopback.
func (s *ClientKeyStore) loadSnapshot() *clientKeySnapshot {
	cfg := gwcfg.Current()
	if cfg.ChildAccountWorker {
		return nil
	}
	stateDB := GatewayStateDB
	if snap := s.snap.Load(); snap != nil && snap.loaded && snap.gatewayStateDB == stateDB {
		if snap.cfgPtr == cfg {
			return snap
		}
		if snap.clientKeysFile == cfg.ClientKeysFile &&
			snap.accountsFile == cfg.AccountsFile &&
			snap.cfgStateDB == cfg.GatewayStateDB {
			return snap
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ensureLoadedLocked(cfg, stateDB)
}

func (s *ClientKeyStore) saveLocked() error {
	b, err := json.MarshalIndent(clientKeysFileSchema{Version: 1, Keys: s.keys}, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomicFileWithPerm(s.path, append(b, '\n'), 0o600, false)
}

// LoadError reports a fail-closed condition (unreadable or corrupt store file).
func (s *ClientKeyStore) LoadError() error {
	snap := s.loadSnapshot()
	if snap == nil {
		return nil
	}
	return snap.loadErr
}

// HasAny reports whether any client key record exists (enabled or not). Issuing a key turns
// data-plane auth on even without AGY_API_KEYS, and disabling a key must not silently reopen it.
func (s *ClientKeyStore) HasAny() bool {
	snap := s.loadSnapshot()
	if snap == nil {
		return false
	}
	return len(snap.keys) > 0 || snap.loadErr != nil
}

func sha256StringZeroAlloc(s string) [sha256.Size]byte {
	if len(s) <= 128 {
		var buf [128]byte
		n := copy(buf[:], s)
		return sha256.Sum256(buf[:n])
	}
	return sha256.Sum256([]byte(s))
}

func (snap *clientKeySnapshot) lookupEntry(candidate string) (*clientKeyEntry, bool) {
	if snap == nil || len(snap.byHash) == 0 || !looksLikeClientKey(candidate) {
		return nil, false
	}
	sum := sha256StringZeroAlloc(candidate)
	entry, ok := snap.byHash[sum]
	if !ok || entry == nil {
		return nil, false
	}
	if subtle.ConstantTimeCompare(entry.digest[:], sum[:]) != 1 {
		return nil, false
	}
	return entry, true
}

func (s *ClientKeyStore) lookupEntry(candidate string) (*clientKeyEntry, bool) {
	if !looksLikeClientKey(candidate) {
		return nil, false
	}
	return s.loadSnapshot().lookupEntry(candidate)
}

// Lookup returns the record for candidate regardless of enabled state.
func (s *ClientKeyStore) Lookup(candidate string) (ClientAPIKey, bool) {
	entry, ok := s.lookupEntry(candidate)
	if !ok {
		return ClientAPIKey{}, false
	}
	return entry.key, true
}

// MatchReadOnly returns an enabled client key for candidate without updating lastUsed.
func (s *ClientKeyStore) MatchReadOnly(candidate string) (ClientAPIKey, bool) {
	entry, ok := s.lookupEntry(candidate)
	if !ok || !entry.key.Enabled {
		return ClientAPIKey{}, false
	}
	return entry.key, true
}

// Match returns an enabled client key for candidate and records its last use (throttled to 1s).
func (s *ClientKeyStore) Match(candidate string) (ClientAPIKey, bool) {
	entry, ok := s.lookupEntry(candidate)
	if !ok || !entry.key.Enabled {
		return ClientAPIKey{}, false
	}
	entry.touchLastUsed(time.Now().Unix())
	return entry.key, true
}

func (s *ClientKeyStore) List() []ClientAPIKey {
	snap := s.loadSnapshot()
	if snap == nil || len(snap.keys) == 0 {
		return []ClientAPIKey{}
	}
	out := make([]ClientAPIKey, len(snap.keys))
	for i, k := range snap.keys {
		out[i] = cloneClientAPIKey(k)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (s *ClientKeyStore) LastUsed(id string) time.Time {
	snap := s.loadSnapshot()
	if snap == nil {
		return time.Time{}
	}
	if entry, ok := snap.byID[id]; ok && entry != nil && entry.lastUsedUnix != nil {
		if ts := entry.lastUsedUnix.Load(); ts > 0 {
			return time.Unix(ts, 0).UTC()
		}
	}
	return time.Time{}
}

// ClientKeyInput is the mutable part of a client key accepted from the dashboard.
type ClientKeyInput struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	Notes         string   `json:"notes"`
	Scope         string   `json:"scope"`
	ScopeID       string   `json:"scopeId"`
	AllowedModels []string `json:"allowedModels"`
	Enabled       *bool    `json:"enabled"`
}

func normalizeClientKeyScope(scope, scopeID string) (string, string) {
	scope = strings.ToLower(strings.TrimSpace(scope))
	scopeID = strings.ToLower(strings.TrimSpace(scopeID))
	switch scope {
	case ClientKeyScopeGroup, ClientKeyScopeAccount:
		return scope, scopeID
	default:
		return ClientKeyScopeGlobal, ""
	}
}

func truncateRunesClean(s string, n int) string {
	s = strings.TrimSpace(s)
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}

func validateClientKeyInput(in *ClientKeyInput) error {
	in.Name = truncateRunesClean(in.Name, clientKeyMaxNameRunes)
	in.Notes = truncateRunesClean(in.Notes, clientKeyMaxNoteRunes)
	rawScope := strings.ToLower(strings.TrimSpace(in.Scope))
	if rawScope != "" && rawScope != ClientKeyScopeGlobal && rawScope != ClientKeyScopeGroup && rawScope != ClientKeyScopeAccount {
		return fmt.Errorf("不支持的作用域 %q (可选 global / group / account)", in.Scope)
	}
	in.Scope, in.ScopeID = normalizeClientKeyScope(in.Scope, in.ScopeID)
	switch in.Scope {
	case ClientKeyScopeGroup:
		if !validAccountIDRe.MatchString(in.ScopeID) {
			return errors.New("分组作用域需要合法的分组 ID")
		}
		if _, ok := GlobalAccountManager.GetGroup(in.ScopeID); !ok {
			return fmt.Errorf("分组 %q 不存在", in.ScopeID)
		}
	case ClientKeyScopeAccount:
		if !validAccountIDRe.MatchString(in.ScopeID) {
			return errors.New("账号作用域需要合法的账号 ID")
		}
		if _, ok := GlobalAccountManager.GetAccount(in.ScopeID); !ok {
			return fmt.Errorf("账号 %q 不存在", in.ScopeID)
		}
	}
	if len(in.AllowedModels) > 0 {
		in.AllowedModels = normalizeCanonicalModelList(in.AllowedModels)
	} else {
		in.AllowedModels = nil
	}
	return nil
}

// Create issues a new key and returns the record plus the one-time plaintext.
func (s *ClientKeyStore) Create(in ClientKeyInput) (ClientAPIKey, string, error) {
	if err := validateClientKeyInput(&in); err != nil {
		return ClientAPIKey{}, "", err
	}
	plain, err := generateClientKeyPlaintext()
	if err != nil {
		return ClientAPIKey{}, "", errors.New("无法生成随机密钥")
	}
	now := time.Now().UTC()
	rec := ClientAPIKey{
		ID:            "ck-" + randomHex(6),
		Name:          in.Name,
		Notes:         in.Notes,
		Hash:          clientKeyDigest(plain),
		Preview:       clientKeyPreview(plain),
		Scope:         in.Scope,
		ScopeID:       in.ScopeID,
		AllowedModels: in.AllowedModels,
		Enabled:       in.Enabled == nil || *in.Enabled,
		CreatedAt:     now,
		UpdatedAt:     now,
	}
	if rec.Name == "" {
		rec.Name = rec.ID
	}
	cfg := gwcfg.Current()
	stateDB := GatewayStateDB
	s.mu.Lock()
	defer s.mu.Unlock()
	if !cfg.ChildAccountWorker {
		s.ensureLoadedLocked(cfg, stateDB)
	}
	if s.loadErr != nil {
		return ClientAPIKey{}, "", s.loadErr
	}
	if len(s.keys) >= clientKeyMaxCount {
		return ClientAPIKey{}, "", fmt.Errorf("客户端 Key 数量已达上限 %d", clientKeyMaxCount)
	}
	prev := s.keys
	s.keys = append(append([]ClientAPIKey{}, s.keys...), rec)
	if err := s.saveLocked(); err != nil {
		s.keys = prev
		return ClientAPIKey{}, "", errors.New("保存客户端 Key 失败")
	}
	s.publishSnapshotLocked(cfg, stateDB, true)
	return cloneClientAPIKey(rec), plain, nil
}

// Update edits metadata/scope/models/enabled state; the secret itself never changes.
func (s *ClientKeyStore) Update(in ClientKeyInput) (ClientAPIKey, error) {
	id := strings.TrimSpace(in.ID)
	if id == "" {
		return ClientAPIKey{}, errors.New("缺少 Key ID")
	}
	if err := validateClientKeyInput(&in); err != nil {
		return ClientAPIKey{}, err
	}
	cfg := gwcfg.Current()
	stateDB := GatewayStateDB
	s.mu.Lock()
	defer s.mu.Unlock()
	if !cfg.ChildAccountWorker {
		s.ensureLoadedLocked(cfg, stateDB)
	}
	if s.loadErr != nil {
		return ClientAPIKey{}, s.loadErr
	}
	for i := range s.keys {
		if s.keys[i].ID != id {
			continue
		}
		prev := append([]ClientAPIKey{}, s.keys...)
		k := s.keys[i]
		if in.Name != "" {
			k.Name = in.Name
		}
		k.Notes = in.Notes
		k.Scope, k.ScopeID = in.Scope, in.ScopeID
		k.AllowedModels = in.AllowedModels
		if in.Enabled != nil {
			k.Enabled = *in.Enabled
		}
		k.UpdatedAt = time.Now().UTC()
		s.keys[i] = k
		if err := s.saveLocked(); err != nil {
			s.keys = prev
			return ClientAPIKey{}, errors.New("保存客户端 Key 失败")
		}
		s.publishSnapshotLocked(cfg, stateDB, true)
		return cloneClientAPIKey(k), nil
	}
	return ClientAPIKey{}, fmt.Errorf("客户端 Key %q 不存在", id)
}

// SetEnabled toggles a key without touching other fields.
func (s *ClientKeyStore) SetEnabled(id string, enabled bool) (ClientAPIKey, error) {
	cfg := gwcfg.Current()
	stateDB := GatewayStateDB
	s.mu.Lock()
	defer s.mu.Unlock()
	if !cfg.ChildAccountWorker {
		s.ensureLoadedLocked(cfg, stateDB)
	}
	if s.loadErr != nil {
		return ClientAPIKey{}, s.loadErr
	}
	for i := range s.keys {
		if s.keys[i].ID == id {
			prev := s.keys[i]
			s.keys[i].Enabled = enabled
			s.keys[i].UpdatedAt = time.Now().UTC()
			if err := s.saveLocked(); err != nil {
				s.keys[i] = prev
				return ClientAPIKey{}, errors.New("保存客户端 Key 失败")
			}
			s.publishSnapshotLocked(cfg, stateDB, true)
			return cloneClientAPIKey(s.keys[i]), nil
		}
	}
	return ClientAPIKey{}, fmt.Errorf("客户端 Key %q 不存在", id)
}

// Delete revokes a key permanently.
func (s *ClientKeyStore) Delete(id string) error {
	id = strings.TrimSpace(id)
	cfg := gwcfg.Current()
	stateDB := GatewayStateDB
	s.mu.Lock()
	defer s.mu.Unlock()
	if !cfg.ChildAccountWorker {
		s.ensureLoadedLocked(cfg, stateDB)
	}
	if s.loadErr != nil {
		return s.loadErr
	}
	for i := range s.keys {
		if s.keys[i].ID == id {
			prev := s.keys
			s.keys = append(append([]ClientAPIKey{}, s.keys[:i]...), s.keys[i+1:]...)
			if err := s.saveLocked(); err != nil {
				s.keys = prev
				return errors.New("保存客户端 Key 失败")
			}
			s.publishSnapshotLocked(cfg, stateDB, true)
			return nil
		}
	}
	return fmt.Errorf("客户端 Key %q 不存在", id)
}

// --- Request integration ---

// clientKeyForRequest returns the enabled client key presented by r without mutating lastUsed.
// Reads from single-pass resolvedCallerAuth in r.Context() when available (0 SHA-256 hashes, 0 locks).
func clientKeyForRequest(r *http.Request) (ClientAPIKey, bool) {
	if r == nil {
		return ClientAPIKey{}, false
	}
	if resolved := resolvedCallerAuthFromContext(r.Context()); resolved != nil {
		return resolved.clientKey, resolved.hasClientKey
	}
	return GlobalClientKeys.MatchReadOnly(requestKey(r))
}

// ResetForTest clears in-memory cached state so tests can cleanly reinitialize.
func (s *ClientKeyStore) ResetForTest() {
	s.mu.Lock()
	s.path = ""
	s.loaded = false
	s.loadErr = nil
	s.keys = nil
	s.snap.Store(nil)
	s.mu.Unlock()
}

type cachedRoutingHintsCtxKey struct{}

// withCachedRoutingHints stores extracted requestRoutingHints in r.Context() so downstream
// routing (extractRequestRoutingHintsV2WithWriter / TryRouteAPIRequestWithFinish) avoids
// redundant JSON parsing. The cached copy clears rawBody so clearPreReadBody(r) can still
// release large payloads for GC before SSE streaming begins.
func withCachedRoutingHints(r *http.Request, hints requestRoutingHints) *http.Request {
	if r == nil {
		return nil
	}
	h := hints
	h.rawBody = nil
	return r.WithContext(context.WithValue(r.Context(), cachedRoutingHintsCtxKey{}, &h))
}

// cachedRoutingHintsFromContext returns cached requestRoutingHints previously attached to r.Context(),
// re-hydrating rawBody from preReadBodyFromContext(r) if still present.
func cachedRoutingHintsFromContext(r *http.Request) (requestRoutingHints, bool) {
	if r == nil {
		return requestRoutingHints{}, false
	}
	h, ok := r.Context().Value(cachedRoutingHintsCtxKey{}).(*requestRoutingHints)
	if !ok || h == nil {
		return requestRoutingHints{}, false
	}
	out := *h
	if pre, hasPre := preReadBodyFromContext(r); hasPre {
		out.rawBody = pre
	}
	return out, true
}

func isClientKeyModelGatedPath(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	p := cleanGeminiV1BetaPath(r.URL.Path)
	if r.Method == http.MethodGet {
		return strings.HasPrefix(p, "/v1beta/models/") && strings.Trim(strings.TrimPrefix(p, "/v1beta/models/"), "/") != ""
	}
	if r.Method != http.MethodPost {
		return false
	}
	switch p {
	case "/v1/messages", "/v1/chat/completions", "/v1/responses", "/v1/messages/count_tokens",
		"/v1/images/generations", "/v1/images/edits":
		return true
	}
	return strings.HasPrefix(p, "/v1beta/models/")
}

func resolvePathOnlyClientKeyModel(r *http.Request) (canonicalModel string, invalidPathModel, pathDetermined bool) {
	if r == nil || r.URL == nil {
		return "", false, false
	}
	p := cleanGeminiV1BetaPath(r.URL.Path)
	if r.Method == http.MethodPost && (p == "/v1/images/generations" || p == "/v1/images/edits") {
		return imageGenServedModel, false, true
	}
	if strings.HasPrefix(p, "/v1beta/models/") {
		rest := strings.TrimPrefix(p, "/v1beta/models/")
		if r.Method == http.MethodGet {
			rest = strings.TrimSpace(strings.TrimPrefix(rest, "models/"))
			if IsPiUltraModelName(rest) {
				if piSel, okPi := ResolvePiUltraModel(rest); okPi {
					return piSel.Spec.ID, false, true
				}
				return strings.ToLower(strings.TrimSpace(rest)), false, true
			}
			if rest != "" && !strings.ContainsAny(rest, ":/") {
				if isImageGenCanonicalModel(rest) {
					return imageGenServedModel, false, true
				}
				return ResolveRequestedModel(rest, nil).Model.ID, false, true
			}
			return "", false, true
		}
		if r.Method == http.MethodPost {
			colon := strings.LastIndexByte(rest, ':')
			if colon > 0 {
				rawModel := strings.TrimPrefix(strings.TrimSpace(rest[:colon]), "models/")
				action := strings.TrimSpace(rest[colon+1:])
				if IsPiUltraModelName(rawModel) {
					if piSel, okPi := ResolvePiUltraModel(rawModel); okPi {
						return piSel.Spec.ID, false, true
					}
					return strings.ToLower(strings.TrimSpace(rawModel)), false, true
				}
				if action == "generateContent" || action == "streamGenerateContent" {
					if piCanon, okPi := resolvePiUltraCanonicalModelForRequest(r, rawModel); okPi {
						return piCanon, false, true
					}
				}
				if rawModel == "" || strings.ContainsAny(rawModel, ":/") {
					return "", true, true
				}
				if isImageGenCanonicalModel(rawModel) {
					return imageGenServedModel, false, true
				}
				return ResolveRequestedModel(rawModel, nil).Model.ID, false, true
			}
			return "", false, true
		}
	}
	return "", false, false
}

// enforceClientKeyModelAllowlist rejects data-plane requests whose model is outside the
// presenting client key's allowlist. Returns (r, false) after writing an error response.
func enforceClientKeyModelAllowlist(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	ck, ok := clientKeyForRequest(r)
	if !ok || len(ck.AllowedModels) == 0 || !isClientKeyModelGatedPath(r) {
		return r, true
	}
	p := cleanGeminiV1BetaPath(r.URL.Path)
	if canonicalModel, invalidPathModel, pathDetermined := resolvePathOnlyClientKeyModel(r); pathDetermined {
		if invalidPathModel {
			writeAccountRouteError(w, p, http.StatusBadRequest, "invalid_request_error", "invalid_model_path", "Invalid model identifier in path")
			return r, false
		}
		if canonicalModel != "" && !ck.AllowsModel(canonicalModel) {
			writeAccountRouteError(w, p, http.StatusForbidden, "permission_error", "model_not_allowed",
				fmt.Sprintf("model %q is not allowed for this API key", canonicalModel))
			return r, false
		}
		return r, true
	}
	hints, hasCached := cachedRoutingHintsFromContext(r)
	if !hasCached {
		hints = extractRequestRoutingHintsV2WithWriter(w, r)
	}
	if hints.tooLarge {
		writeAccountRouteError(w, p, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", "Request body exceeds maximum size")
		return r, false
	}
	if hints.readErr != nil {
		writeAccountRouteError(w, p, http.StatusBadRequest, "invalid_request_error", "body_read_error", "Failed to read request body")
		return r, false
	}
	if hints.rawBody != nil {
		r = withPreReadBody(r, hints.rawBody)
	}
	if !hasCached {
		r = withCachedRoutingHints(r, hints)
	}
	if hints.malformedJSON {
		return r, true
	}
	modelID := hints.canonicalModel
	if modelID == "" {
		modelID = ResolveRequestedModel("", nil).Model.ID
	}
	if !ck.AllowsModel(modelID) {
		clearPreReadBody(r)
		writeAccountRouteError(w, p, http.StatusForbidden, "permission_error", "model_not_allowed",
			fmt.Sprintf("model %q is not allowed for this API key", modelID))
		return r, false
	}
	return r, true
}

// filterModelsByClientKey trims /v1/models and /v1beta/models listings to the client key allowlist.
func filterModelsByClientKey(r *http.Request, items []map[string]any, idField string) []map[string]any {
	ck, ok := clientKeyForRequest(r)
	if !ok || len(ck.AllowedModels) == 0 {
		return items
	}
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		idStr, _ := item[idField].(string)
		idStr = strings.TrimPrefix(idStr, "models/")
		cid := ""
		if isImageGenCanonicalModel(idStr) {
			cid = imageGenServedModel
		} else if piSel, okPi := ResolvePiUltraModel(idStr); okPi {
			cid = piSel.Spec.ID
		} else {
			cid = ResolveRequestedModel(idStr, nil).Model.ID
		}
		if ck.AllowsModel(cid) {
			out = append(out, item)
		}
	}
	return out
}

// --- Dashboard management API (/api/client-keys*) ---

func writeClientKeysJSON(w http.ResponseWriter, code int, v any) {
	if code != http.StatusOK {
		w.WriteHeader(code)
	}
	_ = json.NewEncoder(w).Encode(v)
}

// HandleClientKeysAPI serves the dashboard-only client key lifecycle endpoints.
func HandleClientKeysAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	path := r.URL.Path

	if r.Method == http.MethodGet && path == "/api/client-keys" {
		keys := GlobalClientKeys.List()
		views := make([]map[string]any, 0, len(keys))
		for _, k := range keys {
			views = append(views, k.PublicView(GlobalClientKeys.LastUsed(k.ID)))
		}
		resp := map[string]any{
			"ok":                  true,
			"keys":                views,
			"dashboardAuth":       dashboardAuthMode(),
			"dataPlaneAuthActive": dataPlaneAuthEnabled(),
		}
		if err := GlobalClientKeys.LoadError(); err != nil {
			resp["storeError"] = err.Error()
		}
		writeClientKeysJSON(w, http.StatusOK, resp)
		return
	}

	if r.Method != http.MethodPost && r.Method != http.MethodDelete {
		writeClientKeysJSON(w, http.StatusMethodNotAllowed, map[string]any{"ok": false, "error": "method not allowed"})
		return
	}
	if !requireDashboardMutationGuard(w, r) {
		return
	}
	if !dashboardAuthEnabled() {
		writeClientKeysJSON(w, http.StatusForbidden, map[string]any{"ok": false,
			"error": "请先配置 AGY_DASHBOARD_PASSWORD（或 AGY_API_KEYS）保护管理后台，再签发客户端 Key"})
		return
	}

	switch {
	case r.Method == http.MethodPost && path == "/api/client-keys":
		var in ClientKeyInput
		if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&in); err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "JSON 格式错误"})
			return
		}
		rec, plain, err := GlobalClientKeys.Create(in)
		if err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		LogEvent("CLIENT_KEY_CREATED", "Client API key issued", map[string]any{"id": rec.ID, "scope": rec.Scope, "scopeId": rec.ScopeID})
		writeClientKeysJSON(w, http.StatusOK, map[string]any{"ok": true, "key": rec.PublicView(time.Time{}), "secret": plain})
	case r.Method == http.MethodPost && path == "/api/client-keys/update":
		var in ClientKeyInput
		if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&in); err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "JSON 格式错误"})
			return
		}
		rec, err := GlobalClientKeys.Update(in)
		if err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		LogEvent("CLIENT_KEY_UPDATED", "Client API key updated", map[string]any{"id": rec.ID, "enabled": rec.Enabled})
		writeClientKeysJSON(w, http.StatusOK, map[string]any{"ok": true, "key": rec.PublicView(GlobalClientKeys.LastUsed(rec.ID))})
	case r.Method == http.MethodPost && path == "/api/client-keys/toggle":
		var in struct {
			ID      string `json:"id"`
			Enabled bool   `json:"enabled"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&in); err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "JSON 格式错误"})
			return
		}
		rec, err := GlobalClientKeys.SetEnabled(strings.TrimSpace(in.ID), in.Enabled)
		if err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		LogEvent("CLIENT_KEY_UPDATED", "Client API key toggled", map[string]any{"id": rec.ID, "enabled": rec.Enabled})
		writeClientKeysJSON(w, http.StatusOK, map[string]any{"ok": true, "key": rec.PublicView(GlobalClientKeys.LastUsed(rec.ID))})
	case r.Method == http.MethodDelete && path == "/api/client-keys":
		id := strings.TrimSpace(r.URL.Query().Get("id"))
		if err := GlobalClientKeys.Delete(id); err != nil {
			writeClientKeysJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": err.Error()})
			return
		}
		LogEvent("CLIENT_KEY_REVOKED", "Client API key revoked", map[string]any{"id": id})
		writeClientKeysJSON(w, http.StatusOK, map[string]any{"ok": true})
	default:
		writeClientKeysJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "not found"})
	}
}
