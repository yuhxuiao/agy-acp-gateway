package cleanroom

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

var (
	// Match full official Google ToS restriction sentences or the exact "Submit Appeal: https://..." line.
	// Bare tokens like "TOS_VIOLATION" or "antigravity.google.com/appeal" alone are intentionally NOT
	// matched here so editing/quoting docs or source code never false-trips the global breaker; those
	// require HTTP 403 / PERMISSION_DENIED / terminal notice context via tos403Re below.
	tosPhraseRe = regexp.MustCompile(`(?i)violation of Terms of Service|This service has been disabled in this account|account has been (?:suspended|disabled|terminated) for violating|Please submit an appeal to continue using this product|Submit Appeal:\s*https?://antigravity\.google\.com/appeal`)
	tos403Re    = regexp.MustCompile(`(?i)(?:\b403\b|PERMISSION_DENIED|Agent execution terminated).*?(?:Terms of Service|disabled in this account|suspended|TOS_VIOLATION|submit an appeal|antigravity\.google\.com/appeal)|(?:Terms of Service|disabled in this account|TOS_VIOLATION|submit an appeal|antigravity\.google\.com/appeal).*?(?:\b403\b|PERMISSION_DENIED|Agent execution terminated)`)
	tosSoftRe   = regexp.MustCompile(`(?i)^\s*(?:⚠\s*)?(?:(?:error[: ]+|\b403\b[: ]+|PERMISSION_DENIED[: ]+)\s*)?(?:This service has been disabled in this account(?: for violation of Terms of Service)?|Please submit an appeal to continue using this product)[.!]?(?:\s*\r?\n\s*Submit Appeal:\s*https?://antigravity\.google\.com/appeal\S*)?\s*$`)
)

// IsTosViolationError detects upstream ToS suspension/account-disabled errors from RPC error strings.
func IsTosViolationError(text string) bool {
	return tosPhraseRe.MatchString(text) || tos403Re.MatchString(text)
}

// IsTosSoftNotice detects inline assistant notice messages reporting an account ToS restriction.
func IsTosSoftNotice(text string) bool {
	return tosSoftRe.MatchString(text)
}

// WriteTosMarker atomically writes the persistent ToS circuit marker file and returns any I/O error.
func WriteTosMarker(target, reason string) (sanitizedReason string, err error) {
	sanitizedReason = gwcfg.TruncateRunes(gwcfg.RedactSecretsInString(strings.TrimSpace(reason)), 500)
	if target == "" {
		return sanitizedReason, errors.New("marker path unavailable")
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return sanitizedReason, err
	}
	payload, _ := json.Marshal(map[string]any{
		"tripped":   true,
		"trippedAt": time.Now().UTC().Format(time.RFC3339),
		"reason":    sanitizedReason,
	})
	f, err := os.CreateTemp(filepath.Dir(target), ".tos-tripped-*")
	if err != nil {
		return sanitizedReason, err
	}
	tmp := f.Name()
	_, wErr := f.Write(payload)
	if wErr == nil {
		wErr = f.Chmod(0600)
	}
	if wErr == nil {
		wErr = f.Sync()
	}
	closeErr := f.Close()
	if wErr == nil {
		wErr = closeErr
	}
	if wErr != nil {
		_ = os.Remove(tmp)
		return sanitizedReason, wErr
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return sanitizedReason, err
	}
	return sanitizedReason, nil
}

// ReadTosMarker checks a ToS marker file on disk.
func ReadTosMarker(target string) (present bool, unreadable bool, reason string) {
	if target == "" {
		return false, false, ""
	}
	raw, err := os.ReadFile(target)
	if err == nil {
		var p struct {
			Reason string `json:"reason"`
		}
		_ = json.Unmarshal(raw, &p)
		if p.Reason != "" {
			reason = gwcfg.RedactSecretsInString(p.Reason)
		}
		return true, false, reason
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, false, ""
	}
	return false, true, "Circuit marker cannot be read"
}

// WriteVerifyMarker atomically writes a persistent per-account verify-required marker file (0600).
func WriteVerifyMarker(target, reason, verifyURL string) (sanitizedReason, sanitizedURL string, err error) {
	sanitizedReason = gwcfg.TruncateRunes(gwcfg.RedactSecretsInString(strings.TrimSpace(reason)), 500)
	rawURL := strings.TrimSpace(verifyURL)
	if rawURL != "" {
		redURL := gwcfg.RedactSecretsInString(rawURL)
		if redURL == rawURL && strings.HasPrefix(strings.ToLower(redURL), "https://") && len(redURL) <= 512 && !strings.Contains(redURL, "[REDACTED]") {
			sanitizedURL = redURL
		}
	}
	if target == "" {
		return sanitizedReason, sanitizedURL, errors.New("marker path unavailable")
	}
	if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		return sanitizedReason, sanitizedURL, err
	}
	payloadMap := map[string]any{
		"verificationRequired": true,
		"detectedAt":           time.Now().UTC().Format(time.RFC3339),
		"reason":               sanitizedReason,
	}
	if sanitizedURL != "" {
		payloadMap["url"] = sanitizedURL
	}
	payload, _ := json.Marshal(payloadMap)
	f, err := os.CreateTemp(filepath.Dir(target), ".verify-required-*")
	if err != nil {
		return sanitizedReason, sanitizedURL, err
	}
	tmp := f.Name()
	_, wErr := f.Write(payload)
	if wErr == nil {
		wErr = f.Chmod(0600)
	}
	if wErr == nil {
		wErr = f.Sync()
	}
	closeErr := f.Close()
	if wErr == nil {
		wErr = closeErr
	}
	if wErr != nil {
		_ = os.Remove(tmp)
		return sanitizedReason, sanitizedURL, wErr
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return sanitizedReason, sanitizedURL, err
	}
	return sanitizedReason, sanitizedURL, nil
}

// ReadVerifyMarker reads a persistent per-account verify-required marker file from disk.
func ReadVerifyMarker(target string) (present bool, unreadable bool, reason string, verifyURL string, detectedAt time.Time) {
	if target == "" {
		return false, false, "", "", time.Time{}
	}
	fi, statErr := os.Lstat(target)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return false, false, "", "", time.Time{}
		}
		return false, true, "Verification marker cannot be read", "", time.Time{}
	}
	if fi.Mode()&os.ModeSymlink != 0 || fi.IsDir() {
		return false, true, "Verification marker is not a regular file", "", time.Time{}
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, false, "", "", time.Time{}
		}
		return false, true, "Verification marker cannot be read", "", time.Time{}
	}
	var p struct {
		Reason     string `json:"reason"`
		URL        string `json:"url"`
		DetectedAt string `json:"detectedAt"`
	}
	_ = json.Unmarshal(raw, &p)
	if p.Reason != "" {
		reason = gwcfg.TruncateRunes(gwcfg.RedactSecretsInString(strings.TrimSpace(p.Reason)), 500)
	}
	if reason == "" {
		reason = "VALIDATION_REQUIRED (restored from persistent verify-required marker)"
	}
	if rawURL := strings.TrimSpace(p.URL); rawURL != "" {
		redURL := gwcfg.RedactSecretsInString(rawURL)
		if redURL == rawURL && strings.HasPrefix(strings.ToLower(redURL), "https://") && len(redURL) <= 512 && !strings.Contains(redURL, "[REDACTED]") {
			verifyURL = redURL
		}
	}
	if ts := strings.TrimSpace(p.DetectedAt); ts != "" {
		if parsed, tErr := time.Parse(time.RFC3339, ts); tErr == nil {
			detectedAt = parsed
		}
	}
	return true, false, reason, verifyURL, detectedAt
}

// RemoveMarkerFile removes a persistent marker file if it exists.
func RemoveMarkerFile(target string) error {
	if target == "" {
		return nil
	}
	err := os.Remove(target)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

const tosNegCacheTTL = time.Second

// TosBreaker encapsulates a thread-safe persistent ToS circuit breaker without global engine coupling.
type TosBreaker struct {
	mu              sync.Mutex
	trippedMem      atomic.Bool
	negCacheUntilNs atomic.Int64
	reasonMem       string
	persisted       bool
	tosFile         string
	onTrip          func()
}

// NewTosBreaker constructs a standalone TosBreaker bound to tosFile and an optional onTrip shutdown callback.
func NewTosBreaker(tosFile string, onTrip func()) *TosBreaker {
	return &TosBreaker{
		tosFile: tosFile,
		onTrip:  onTrip,
	}
}

// ResetNegativeCache invalidates any cached negative disk check so the next IsTripped call re-stats immediately.
func (b *TosBreaker) ResetNegativeCache() {
	b.negCacheUntilNs.Store(0)
}

// Trip latches the breaker in memory, attempts atomic marker persistence, and fires onTrip outside the lock.
func (b *TosBreaker) Trip(reason string) error {
	b.mu.Lock()
	b.negCacheUntilNs.Store(0)
	b.trippedMem.Store(true)
	sanitized, persistErr := WriteTosMarker(b.tosFile, reason)
	b.reasonMem = sanitized
	if persistErr == nil {
		b.persisted = true
	}
	b.mu.Unlock()
	if b.onTrip != nil {
		b.onTrip()
	}
	return persistErr
}

// IsTripped returns whether the breaker is currently tripped along with the redacted reason.
// Negative disk checks (file absent) are cached for 1s atomically to avoid hot-path syscalls.
func (b *TosBreaker) IsTripped() (bool, string) {
	if !b.trippedMem.Load() {
		if b.tosFile == "" {
			return false, ""
		}
		if until := b.negCacheUntilNs.Load(); until > 0 && time.Now().UnixNano() < until {
			return false, ""
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tosFile == "" {
		return b.trippedMem.Load(), b.reasonMem
	}
	present, unreadable, reason := ReadTosMarker(b.tosFile)
	if present {
		b.negCacheUntilNs.Store(0)
		b.trippedMem.Store(true)
		b.persisted = true
		if reason != "" {
			b.reasonMem = reason
		}
		return true, b.reasonMem
	}
	if unreadable {
		b.negCacheUntilNs.Store(0)
		b.trippedMem.Store(true)
		b.reasonMem = reason
		return true, b.reasonMem
	}
	if b.persisted {
		b.trippedMem.Store(false)
		b.reasonMem = ""
		b.persisted = false
	}
	if !b.trippedMem.Load() {
		b.negCacheUntilNs.Store(time.Now().Add(tosNegCacheTTL).UnixNano())
	}
	return b.trippedMem.Load(), b.reasonMem
}
