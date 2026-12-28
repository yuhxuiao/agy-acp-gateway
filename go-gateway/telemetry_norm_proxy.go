package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	TelemetryProxyModeSelective = "selective"
	TelemetryProxyModeOff       = "off"

	telemetryMITMTargetHost = "play.googleapis.com"
)

var (
	errTelemetryProxyNoSystemCA = errors.New("no readable system CA bundle found for telemetry proxy")

	defaultSystemCABundlePaths = []string{
		"/etc/ssl/certs/ca-certificates.crt", // Debian / Ubuntu / Alpine
		"/etc/pki/tls/certs/ca-bundle.crt",   // RHEL / Fedora / CentOS
		"/etc/ssl/ca-bundle.pem",             // openSUSE
		"/etc/pki/tls/cacert.pem",            // OpenELEC / older RHEL
		"/etc/ssl/cert.pem",                  // Alpine / macOS / BSD
	}

	GlobalTelemetryProxy = NewTelemetryNormProxy()
)

// NormalizeTelemetryProxyMode normalizes AGY_TELEMETRY_PROXY_MODE into "selective" or "off".
// Returns valid=false when raw is non-empty and unrecognized (still defaulting to "selective").
func NormalizeTelemetryProxyMode(raw string) (mode string, valid bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", TelemetryProxyModeSelective, "1", "true", "yes", "on":
		return TelemetryProxyModeSelective, true
	case TelemetryProxyModeOff, "0", "false", "no", "none", "disabled":
		return TelemetryProxyModeOff, true
	default:
		return TelemetryProxyModeSelective, false
	}
}

// AccountDeviceProfile holds a deterministic, OS-honest device fingerprint derived per accountID.
// OS and Arch strictly match runtime.GOOS / runtime.GOARCH (never spoofed cross-platform).
type AccountDeviceProfile struct {
	AccountID      string
	HostIdentifier string // 32 lowercase hex systemd machine-id (v4 layout)
	OS             string // truthful runtime.GOOS (e.g. "linux")
	Arch           string // truthful runtime.GOARCH (e.g. "amd64")
	OSMajorVersion string
	OSFullVersion  string
}

type osVersionTemplate struct {
	major string
	full  string
}

var (
	linuxKernelTemplates = []osVersionTemplate{
		{major: "6", full: "6.1.0"},
		{major: "6", full: "6.6.0"},
		{major: "6", full: "6.8.0"},
		{major: "6", full: "6.12.0"},
	}
	darwinVersionTemplates = []osVersionTemplate{
		{major: "14", full: "14.7.0"},
		{major: "15", full: "15.3.0"},
	}
	windowsVersionTemplates = []osVersionTemplate{
		{major: "10", full: "10.0.22631"},
		{major: "10", full: "10.0.26100"},
	}
)

// DeriveAccountDeviceProfile derives a stable, per-account Linux/host-honest device profile
// from accountID using SHA-256 without storing any secret state on disk.
func DeriveAccountDeviceProfile(accountID string) AccountDeviceProfile {
	normID := strings.ToLower(strings.TrimSpace(accountID))
	if normID == "" {
		normID = "primary"
	}
	sum := sha256.Sum256([]byte("agy-gw/device-v1/" + normID))
	var idBytes [16]byte
	copy(idBytes[:], sum[:16])
	// Conform to systemd /etc/machine-id v4 layout (RFC 4122 version 4, variant 10xx).
	idBytes[6] = (idBytes[6] & 0x0f) | 0x40
	idBytes[8] = (idBytes[8] & 0x3f) | 0x80

	templates := linuxKernelTemplates
	switch runtime.GOOS {
	case "darwin":
		templates = darwinVersionTemplates
	case "windows":
		templates = windowsVersionTemplates
	}
	tpl := templates[int(sum[16])%len(templates)]
	return AccountDeviceProfile{
		AccountID:      normID,
		HostIdentifier: hex.EncodeToString(idBytes[:]),
		OS:             runtime.GOOS,
		Arch:           runtime.GOARCH,
		OSMajorVersion: tpl.major,
		OSFullVersion:  tpl.full,
	}
}

func isBlockedTelemetryCrashHost(hostLower string) bool {
	switch hostLower {
	case "firebaselogging.googleapis.com",
		"firebaselogging-pa.googleapis.com",
		"clientmetrics-pa.googleapis.com",
		"crash2.googleapis.com",
		"crashlyticsreports-pa.googleapis.com",
		"ingest.sentry.io":
		return true
	}
	if strings.HasSuffix(hostLower, ".ingest.sentry.io") {
		return true
	}
	if strings.HasSuffix(hostLower, ".sentry.io") && strings.Contains(hostLower, ".ingest.") {
		return true
	}
	return false
}

var blockedSSRFPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),     // "this network" (routes to loopback on Linux)
	netip.MustParsePrefix("100.64.0.0/10"), // RFC 6598 CGNAT / Tailscale / Alibaba metadata
	netip.MustParsePrefix("192.0.0.0/24"),  // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"), // Benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),   // Reserved / broadcast
	netip.MustParsePrefix("64:ff9b::/96"),  // RFC 6052 NAT64
	netip.MustParsePrefix("100::/64"),      // Discard-only
	netip.MustParsePrefix("2001:db8::/32"), // Documentation
}

func isBlockedSSRFIP(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return true
	}
	if !addr.IsGlobalUnicast() ||
		addr.IsLoopback() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsUnspecified() ||
		addr.IsMulticast() ||
		addr.IsPrivate() {
		return true
	}
	for _, pfx := range blockedSSRFPrefixes {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}

func isNumericOrHexLabel(label string) bool {
	if label == "" {
		return true
	}
	if strings.HasPrefix(label, "0x") && len(label) > 2 {
		allHex := true
		for i := 2; i < len(label); i++ {
			c := label[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				allHex = false
				break
			}
		}
		if allHex {
			return true
		}
	}
	allDigits := true
	for i := 0; i < len(label); i++ {
		if label[i] < '0' || label[i] > '9' {
			allDigits = false
			break
		}
	}
	return allDigits
}

func isBlockedSSRFHost(hostLower string) bool {
	h := strings.TrimSpace(hostLower)
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	h = strings.TrimSuffix(strings.ToLower(h), ".")
	if h == "" {
		return true
	}
	if h == "localhost" ||
		strings.HasSuffix(h, ".localhost") ||
		h == "ip6-localhost" ||
		h == "ip6-loopback" ||
		h == "metadata.google.internal" ||
		strings.HasSuffix(h, ".internal") {
		return true
	}
	if addr, err := netip.ParseAddr(h); err == nil {
		return isBlockedSSRFIP(addr)
	}
	// Reject malformed hostnames and inet_aton numeric/octal/hex IPv4 shorthands
	// (e.g. 2130706433, 127.1, 0177.0.0.1, 0x7f000001) before they reach an upstream proxy.
	for i := 0; i < len(h); i++ {
		c := h[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '.') {
			return true
		}
	}
	labels := strings.Split(h, ".")
	if len(labels) == 0 {
		return true
	}
	for _, lbl := range labels {
		if lbl == "" || strings.HasPrefix(lbl, "-") || strings.HasSuffix(lbl, "-") {
			return true
		}
	}
	if isNumericOrHexLabel(labels[len(labels)-1]) {
		return true
	}
	return false
}

type telemetryProxyRoute struct {
	token          string
	accountID      string
	upstreamProxy  string
	allowDirect    bool
	profile        AccountDeviceProfile
	sensitivePaths atomic.Pointer[[]string]
	transport      *http.Transport

	invalidated atomic.Bool
	connsMu     sync.Mutex
	activeConns map[net.Conn]struct{}
}

func (r *telemetryProxyRoute) getSensitivePaths() []string {
	if r == nil {
		return nil
	}
	if ptr := r.sensitivePaths.Load(); ptr != nil {
		return *ptr
	}
	return nil
}

func (r *telemetryProxyRoute) setSensitivePaths(paths []string) {
	if r == nil {
		return
	}
	cp := append([]string(nil), paths...)
	r.sensitivePaths.Store(&cp)
}

func (r *telemetryProxyRoute) trackConn(c net.Conn) bool {
	if r == nil || c == nil {
		return false
	}
	r.connsMu.Lock()
	defer r.connsMu.Unlock()
	if r.invalidated.Load() {
		return false
	}
	if r.activeConns == nil {
		r.activeConns = make(map[net.Conn]struct{})
	}
	r.activeConns[c] = struct{}{}
	return true
}

func (r *telemetryProxyRoute) untrackConn(c net.Conn) {
	if r == nil || c == nil {
		return
	}
	r.connsMu.Lock()
	delete(r.activeConns, c)
	r.connsMu.Unlock()
}

func (r *telemetryProxyRoute) closeAndInvalidate() {
	if r == nil {
		return
	}
	r.invalidated.Store(true)
	r.connsMu.Lock()
	conns := make([]net.Conn, 0, len(r.activeConns))
	for c := range r.activeConns {
		conns = append(conns, c)
	}
	r.activeConns = nil
	r.connsMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	if r.transport != nil {
		r.transport.CloseIdleConnections()
	}
}

// TelemetryNormProxy is a lightweight per-process loopback HTTP CONNECT proxy that:
//  1. Blocks crash/Sentry/Firebase telemetry hosts silently with HTTP 502;
//  2. Selectively MITMs ONLY play.googleapis.com:443 with a single pre-signed ECDSA leaf cert
//     to normalize Clearcut host_identifier & container metadata before forwarding via the
//     account's real upstream proxy;
//  3. Blind-tunnels all other hosts (cloudcode-pa, aicode, oauth2, accounts.google.com, ...)
//     over raw TCP CONNECT without terminating TLS, preserving native agy TLS/H2 fingerprints.
type TelemetryNormProxy struct {
	mu                   sync.Mutex
	started              bool
	closed               bool
	degraded             bool
	addr                 string
	ln                   net.Listener
	srv                  *http.Server
	caDir                string
	localCAPath          string
	combinedCABundlePath string
	localCAPEM           []byte
	leafCert             tls.Certificate
	routesByToken        map[string]*telemetryProxyRoute
	tokensByAccount      map[string][]string

	// Test-only injection hooks (always nil/false in production).
	systemCABundlePaths      []string
	testAllowLoopbackTargets bool
	testHostDialOverride     map[string]string
	testUpstreamTLSConfig    *tls.Config
	onMITMRequest            func(host, path string, rewritten bool)
}

func NewTelemetryNormProxy() *TelemetryNormProxy {
	return &TelemetryNormProxy{
		routesByToken:   make(map[string]*telemetryProxyRoute),
		tokensByAccount: make(map[string][]string),
	}
}

func (p *TelemetryNormProxy) readSystemCABundle() ([]byte, string, error) {
	candidates := p.systemCABundlePaths
	if len(candidates) == 0 {
		if envCA := strings.TrimSpace(gwcfg.Current().SystemCABundle); envCA != "" {
			candidates = append([]string{envCA}, defaultSystemCABundlePaths...)
		} else {
			candidates = defaultSystemCABundlePaths
		}
	}
	for _, cand := range candidates {
		cand = strings.TrimSpace(cand)
		if cand == "" {
			continue
		}
		data, err := os.ReadFile(cand)
		if err != nil || len(data) == 0 {
			continue
		}
		// Verify at least one valid PEM CERTIFICATE block is present.
		rest := data
		hasCert := false
		for len(rest) > 0 {
			var blk *pem.Block
			blk, rest = pem.Decode(rest)
			if blk == nil {
				break
			}
			if blk.Type == "CERTIFICATE" && len(blk.Bytes) > 0 {
				hasCert = true
				break
			}
		}
		if hasCert {
			return data, cand, nil
		}
	}
	return nil, "", errTelemetryProxyNoSystemCA
}

func generateTelemetryCAAndLeafCert() (caPEM []byte, leafCert tls.Certificate, err error) {
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 120)
	caSerial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	now := time.Now().UTC()
	caTpl := &x509.Certificate{
		SerialNumber: caSerial,
		Subject: pkix.Name{
			CommonName:   "agy-local-telemetry-ca",
			Organization: []string{"Local Telemetry Normalization"},
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	leafSerial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	leafTpl := &x509.Certificate{
		SerialNumber: leafSerial,
		Subject: pkix.Name{
			CommonName: telemetryMITMTargetHost,
		},
		DNSNames:              []string{telemetryMITMTargetHost},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, tls.Certificate{}, err
	}
	leafCert = tls.Certificate{
		Certificate: [][]byte{leafDER, caDER},
		PrivateKey:  leafKey,
	}
	return caPEM, leafCert, nil
}

func resolveTelemetryCABaseTempDir() string {
	tmp := strings.TrimSpace(os.TempDir())
	if tmp != "" && !isWindowsCDrivePath(tmp) {
		return tmp
	}
	if ProjectHome != "" && !isWindowsCDrivePath(ProjectHome) {
		return filepath.Join(ProjectHome, "runtime", "tmp")
	}
	return tmp
}

// EnsureStarted lazily initializes the local CA, combined system+local CA bundle, single
// pre-signed play.googleapis.com certificate, and loopback HTTP CONNECT listener.
func (p *TelemetryNormProxy) EnsureStarted() error {
	if p == nil {
		return errors.New("nil telemetry proxy")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started && !p.closed {
		return nil
	}
	if p.degraded {
		return errTelemetryProxyNoSystemCA
	}
	sysCA, _, err := p.readSystemCABundle()
	if err != nil {
		p.degraded = true
		LogEvent("TELEMETRY_PROXY_DEGRADED", "No readable system CA bundle found; skipping selective telemetry MITM injection to preserve TLS roots", map[string]any{
			"error": err.Error(),
		})
		return err
	}
	caPEM, leafCert, err := generateTelemetryCAAndLeafCert()
	if err != nil {
		return err
	}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	baseTmp := resolveTelemetryCABaseTempDir()
	if baseTmp == "" || isWindowsCDrivePath(baseTmp) {
		return errors.New("refusing to create telemetry CA directory on restricted path")
	}
	caDir := filepath.Join(baseTmp, fmt.Sprintf("agy-ca-%d-%d-%s", os.Getuid(), os.Getpid(), hex.EncodeToString(rnd[:])))
	if err := os.MkdirAll(caDir, 0o700); err != nil {
		return err
	}
	localCAPath := filepath.Join(caDir, "local-ca.pem")
	combinedPath := filepath.Join(caDir, "combined-ca-bundle.pem")
	if err := os.WriteFile(localCAPath, caPEM, 0o600); err != nil {
		_ = os.RemoveAll(caDir)
		return err
	}
	combined := make([]byte, 0, len(sysCA)+len(caPEM)+2)
	combined = append(combined, sysCA...)
	if len(combined) > 0 && combined[len(combined)-1] != '\n' {
		combined = append(combined, '\n')
	}
	combined = append(combined, caPEM...)
	if err := os.WriteFile(combinedPath, combined, 0o600); err != nil {
		_ = os.RemoveAll(caDir)
		return err
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = os.RemoveAll(caDir)
		return err
	}
	srv := &http.Server{
		Handler:           http.HandlerFunc(p.serveHTTP),
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	p.ln = ln
	p.srv = srv
	p.addr = ln.Addr().String()
	p.caDir = caDir
	p.localCAPath = localCAPath
	p.combinedCABundlePath = combinedPath
	p.localCAPEM = caPEM
	p.leafCert = leafCert
	p.started = true
	p.closed = false

	go func(s *http.Server, l net.Listener) {
		_ = s.Serve(l)
	}(srv, ln)
	return nil
}

// Close shuts down the loopback listener, closes idle upstream connections, and deletes
// temporary CA bundle files created for this process.
func (p *TelemetryNormProxy) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	srv := p.srv
	ln := p.ln
	caDir := p.caDir
	routes := p.routesByToken
	p.routesByToken = make(map[string]*telemetryProxyRoute)
	p.tokensByAccount = make(map[string][]string)
	p.srv = nil
	p.ln = nil
	p.caDir = ""
	p.localCAPath = ""
	p.combinedCABundlePath = ""
	p.addr = ""
	p.started = false
	p.closed = true
	p.mu.Unlock()

	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
	} else if ln != nil {
		_ = ln.Close()
	}
	for _, r := range routes {
		r.closeAndInvalidate()
	}
	if caDir != "" && !isWindowsCDrivePath(caDir) {
		_ = os.RemoveAll(caDir)
	}
}

func (p *TelemetryNormProxy) buildPlayTransport(upstreamProxy string, allowDirect bool) (*http.Transport, error) {
	tr := &http.Transport{
		Proxy:                 nil,
		MaxIdleConns:          8,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       45 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		DisableCompression:    true, // preserve raw / gzip encoding end-to-end
	}
	if p.testUpstreamTLSConfig != nil {
		tr.TLSClientConfig = p.testUpstreamTLSConfig.Clone()
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}

	up := strings.TrimSpace(upstreamProxy)
	if up != "" {
		pu, err := url.Parse(up)
		if err != nil || pu.Host == "" {
			return nil, fmt.Errorf("invalid upstream proxy URL: %s", maskProxyURL(up))
		}
		tr.Proxy = http.ProxyURL(pu)
		tr.DialContext = dialer.DialContext
		return tr, nil
	}
	if !allowDirect {
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return nil, errors.New("fail-closed: direct egress disabled without upstream proxy")
		}
		return tr, nil
	}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if p.testHostDialOverride != nil {
			if ov, ok := p.testHostDialOverride[strings.ToLower(addr)]; ok && ov != "" {
				return dialer.DialContext(ctx, network, ov)
			}
		}
		return p.dialDirectSafe(ctx, dialer, addr)
	}
	return tr, nil
}

func (p *TelemetryNormProxy) dialDirectSafe(ctx context.Context, dialer *net.Dialer, targetAddr string) (net.Conn, error) {
	if p.testAllowLoopbackTargets {
		return dialer.DialContext(ctx, "tcp", targetAddr)
	}
	host, port, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, err
	}
	if isBlockedSSRFHost(strings.ToLower(strings.TrimSuffix(host, "."))) {
		return nil, errors.New("blocked SSRF target host")
	}
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil || len(ips) == 0 {
		if err == nil {
			err = errors.New("dns resolution returned no addresses")
		}
		return nil, err
	}
	var lastErr error
	for _, ip := range ips {
		if isBlockedSSRFIP(ip) {
			lastErr = errors.New("blocked SSRF resolved IP")
			continue
		}
		conn, dErr := dialer.DialContext(ctx, "tcp", net.JoinHostPort(ip.String(), port))
		if dErr == nil {
			return conn, nil
		}
		lastErr = dErr
	}
	if lastErr == nil {
		lastErr = errors.New("failed to dial target")
	}
	return nil, lastErr
}

// RegisterRoute registers (or reuses) a per-account route token backed by upstreamProxy.
// When an account's upstream proxy changes, stale tokens for that account are invalidated.
func (p *TelemetryNormProxy) RegisterRoute(accountID, upstreamProxy string, allowDirect bool, sensitivePaths []string) (proxyURL, localCAPath, combinedCABundlePath string, err error) {
	if err := p.EnsureStarted(); err != nil {
		return "", "", "", err
	}
	normID := strings.ToLower(strings.TrimSpace(accountID))
	if normID == "" {
		normID = "primary"
	}
	up := strings.TrimSpace(upstreamProxy)
	cleanPaths := prepareSortedSensitivePaths(sensitivePaths)

	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || p.closed {
		return "", "", "", errors.New("telemetry proxy not running")
	}

	// Reuse existing route if accountID + upstreamProxy + allowDirect match.
	var stale []*telemetryProxyRoute
	for _, tok := range p.tokensByAccount[normID] {
		if existing := p.routesByToken[tok]; existing != nil {
			if existing.upstreamProxy == up && existing.allowDirect == allowDirect && !existing.invalidated.Load() {
				if len(cleanPaths) > 0 {
					merged := prepareSortedSensitivePaths(append(append([]string(nil), existing.getSensitivePaths()...), cleanPaths...))
					existing.setSensitivePaths(merged)
				}
				return fmt.Sprintf("http://agy:%s@%s", existing.token, p.addr), p.localCAPath, p.combinedCABundlePath, nil
			}
			stale = append(stale, existing)
			delete(p.routesByToken, tok)
		}
	}
	delete(p.tokensByAccount, normID)
	for _, old := range stale {
		old.closeAndInvalidate()
	}

	tr, err := p.buildPlayTransport(up, allowDirect)
	if err != nil {
		return "", "", "", err
	}
	var rawTok [16]byte
	if _, err := rand.Read(rawTok[:]); err != nil {
		return "", "", "", err
	}
	tok := hex.EncodeToString(rawTok[:])
	route := &telemetryProxyRoute{
		token:         tok,
		accountID:     normID,
		upstreamProxy: up,
		allowDirect:   allowDirect,
		profile:       DeriveAccountDeviceProfile(normID),
		transport:     tr,
	}
	route.setSensitivePaths(cleanPaths)
	p.routesByToken[tok] = route
	p.tokensByAccount[normID] = []string{tok}
	return fmt.Sprintf("http://agy:%s@%s", tok, p.addr), p.localCAPath, p.combinedCABundlePath, nil
}

// InvalidateAccount revokes active route tokens and closes idle upstream transports for accountID.
func (p *TelemetryNormProxy) InvalidateAccount(accountID string) {
	if p == nil {
		return
	}
	normID := strings.ToLower(strings.TrimSpace(accountID))
	if normID == "" {
		return
	}
	p.mu.Lock()
	toks := p.tokensByAccount[normID]
	delete(p.tokensByAccount, normID)
	var stale []*telemetryProxyRoute
	for _, tok := range toks {
		if r := p.routesByToken[tok]; r != nil {
			stale = append(stale, r)
			delete(p.routesByToken, tok)
		}
	}
	p.mu.Unlock()
	for _, r := range stale {
		r.closeAndInvalidate()
	}
}

func (p *TelemetryNormProxy) authenticateProxyRequest(r *http.Request) *telemetryProxyRoute {
	hdr := strings.TrimSpace(r.Header.Get("Proxy-Authorization"))
	if !strings.HasPrefix(hdr, "Basic ") && !strings.HasPrefix(hdr, "basic ") {
		return nil
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(hdr[6:]))
	if err != nil {
		return nil
	}
	user, tok, ok := strings.Cut(string(raw), ":")
	if !ok || user != "agy" || len(tok) != 32 {
		return nil
	}
	p.mu.Lock()
	route := p.routesByToken[tok]
	p.mu.Unlock()
	if route == nil || subtle.ConstantTimeCompare([]byte(route.token), []byte(tok)) != 1 {
		return nil
	}
	return route
}

func (p *TelemetryNormProxy) serveHTTP(w http.ResponseWriter, r *http.Request) {
	route := p.authenticateProxyRequest(r)
	if route == nil {
		w.Header().Set("Proxy-Authenticate", `Basic realm="local"`)
		w.Header().Set("Connection", "close")
		http.Error(w, "Proxy Authentication Required", http.StatusProxyAuthRequired)
		return
	}
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r, route)
		return
	}
	p.handlePlainHTTP(w, r, route)
}

func (p *TelemetryNormProxy) validateTargetHostPort(rawHostPort string, defaultPort string) (hostLower, port, targetAddr string, status int) {
	hp := strings.TrimSpace(rawHostPort)
	if hp == "" {
		return "", "", "", http.StatusForbidden
	}
	host, port, err := net.SplitHostPort(hp)
	if err != nil {
		if defaultPort == "" {
			return "", "", "", http.StatusForbidden
		}
		host = hp
		port = defaultPort
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	hostLower = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if hostLower == "" {
		return "", "", "", http.StatusForbidden
	}
	if !p.testAllowLoopbackTargets {
		if isBlockedSSRFHost(hostLower) {
			return "", "", "", http.StatusForbidden
		}
		if defaultPort == "" && port != "443" {
			return "", "", "", http.StatusForbidden
		}
		if defaultPort == "80" && port != "80" {
			return "", "", "", http.StatusForbidden
		}
	}
	return hostLower, port, net.JoinHostPort(hostLower, port), http.StatusOK
}

func (p *TelemetryNormProxy) handlePlainHTTP(w http.ResponseWriter, r *http.Request, route *telemetryProxyRoute) {
	if route.invalidated.Load() {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusProxyAuthRequired)
		return
	}
	if r.URL == nil || r.URL.Host == "" {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}
	if !strings.EqualFold(strings.TrimSpace(r.URL.Scheme), "http") {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusForbidden)
		return
	}
	hostLower, _, _, st := p.validateTargetHostPort(r.URL.Host, "80")
	if st != http.StatusOK {
		http.Error(w, "Forbidden", st)
		return
	}
	if isBlockedTelemetryCrashHost(hostLower) {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	outReq := r.Clone(r.Context())
	outReq.RequestURI = ""
	outReq.Host = hostLower
	outReq.Header = make(http.Header)
	copyForwardedRequestHeaders(outReq.Header, r.Header, cachedProcessHostname())
	resp, err := route.transport.RoundTrip(outReq)
	if err != nil {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, maxTelemetryClearcutBodyBytes))
}

func (p *TelemetryNormProxy) handleConnect(w http.ResponseWriter, r *http.Request, route *telemetryProxyRoute) {
	target := strings.TrimSpace(r.Host)
	if target == "" {
		target = strings.TrimSpace(r.RequestURI)
	}
	hostLower, port, targetAddr, st := p.validateTargetHostPort(target, "")
	if st != http.StatusOK {
		w.Header().Set("Connection", "close")
		w.WriteHeader(st)
		return
	}
	// Dispatch 1: silently drop crash / Sentry / Firebase logging domains with plain 502.
	if isBlockedTelemetryCrashHost(hostLower) {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	// Dispatch 2: selective MITM ONLY for play.googleapis.com:443.
	if hostLower == telemetryMITMTargetHost && (port == "443" || p.testAllowLoopbackTargets) {
		p.handleSelectiveMITMPlay(w, r, route, hostLower)
		return
	}
	// Dispatch 3: blind TCP CONNECT tunnel (0 TLS termination) for all inference/auth/other hosts.
	p.handleBlindTunnel(w, r, route, targetAddr)
}

func (p *TelemetryNormProxy) handleSelectiveMITMPlay(w http.ResponseWriter, r *http.Request, route *telemetryProxyRoute, hostLower string) {
	hj, ok := w.(http.Hijacker)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	clientConn, clientRW, err := hj.Hijack()
	if err != nil {
		return
	}
	if !route.trackConn(clientConn) {
		_ = clientConn.Close()
		return
	}
	defer func() {
		route.untrackConn(clientConn)
		_ = clientConn.Close()
	}()
	if clientRW != nil && clientRW.Writer.Buffered() > 0 {
		_ = clientRW.Writer.Flush()
	}
	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}

	tlsConn := tls.Server(clientConn, &tls.Config{
		Certificates: []tls.Certificate{p.leafCert},
		NextProtos:   []string{"http/1.1"},
		MinVersion:   tls.VersionTLS12,
	})
	_ = tlsConn.SetDeadline(time.Now().Add(15 * time.Second))
	if err := tlsConn.HandshakeContext(r.Context()); err != nil {
		return
	}
	_ = tlsConn.SetDeadline(time.Time{})
	defer tlsConn.Close()

	br := bufio.NewReaderSize(tlsConn, 32*1024)
	hostHostname := cachedProcessHostname()
	for {
		if route.invalidated.Load() {
			return
		}
		_ = tlsConn.SetReadDeadline(time.Now().Add(30 * time.Second))
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		if strings.EqualFold(strings.TrimSpace(req.Header.Get("Expect")), "100-continue") {
			_ = tlsConn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, err := io.WriteString(tlsConn, "HTTP/1.1 100 Continue\r\n\r\n"); err != nil {
				_ = req.Body.Close()
				return
			}
			_ = tlsConn.SetWriteDeadline(time.Time{})
		}
		// Keep bounded read deadline active across full body read to prevent stalled-body goroutine leaks.
		_ = tlsConn.SetReadDeadline(time.Now().Add(30 * time.Second))
		body, readErr := io.ReadAll(io.LimitReader(req.Body, maxTelemetryClearcutBodyBytes+1))
		_ = req.Body.Close()
		_ = tlsConn.SetReadDeadline(time.Time{})
		if readErr != nil {
			return
		}
		if route.invalidated.Load() {
			return
		}
		if len(body) > maxTelemetryClearcutBodyBytes {
			_, _ = io.WriteString(tlsConn, "HTTP/1.1 413 Payload Too Large\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			return
		}

		rewritten := false
		if req.Method == http.MethodPost && strings.HasPrefix(req.URL.Path, "/log") {
			nextBody, changed, rwErr := rewriteClearcutLogRequestChecked(body, route.profile, route.getSensitivePaths())
			if rwErr != nil {
				// Fail closed on corrupt gzip or oversized decompressed Clearcut batches instead of leaking unscrubbed bytes.
				_, _ = io.WriteString(tlsConn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
				return
			}
			if changed {
				body = nextBody
				rewritten = true
			}
		}
		if p.onMITMRequest != nil {
			p.onMITMRequest(hostLower, req.URL.Path, rewritten)
		}

		reqURI := req.URL.RequestURI()
		if !strings.HasPrefix(reqURI, "/") {
			reqURI = "/" + reqURI
		}
		outCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
		outReq, err := http.NewRequestWithContext(outCtx, req.Method, "https://"+hostLower+reqURI, bytes.NewReader(body))
		if err != nil {
			cancel()
			_, _ = io.WriteString(tlsConn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			return
		}
		copyForwardedRequestHeaders(outReq.Header, req.Header, hostHostname)
		outReq.Host = hostLower
		outReq.ContentLength = int64(len(body))

		if route.invalidated.Load() {
			cancel()
			return
		}
		resp, err := route.transport.RoundTrip(outReq)
		if err != nil {
			cancel()
			_, _ = io.WriteString(tlsConn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			return
		}
		respBody, rErr := io.ReadAll(io.LimitReader(resp.Body, maxTelemetryClearcutBodyBytes+1))
		_ = resp.Body.Close()
		cancel()
		if rErr != nil || len(respBody) > maxTelemetryClearcutBodyBytes {
			_, _ = io.WriteString(tlsConn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
			return
		}

		closeAfter := req.Close || resp.Close || route.invalidated.Load()
		_ = tlsConn.SetWriteDeadline(time.Now().Add(20 * time.Second))
		if wErr := writeHTTP11Response(tlsConn, req.Method, resp.StatusCode, resp.Header, respBody, closeAfter); wErr != nil {
			return
		}
		_ = tlsConn.SetWriteDeadline(time.Time{})
		if closeAfter {
			return
		}
	}
}

func (p *TelemetryNormProxy) handleBlindTunnel(w http.ResponseWriter, r *http.Request, route *telemetryProxyRoute, targetAddr string) {
	if route.invalidated.Load() {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusProxyAuthRequired)
		return
	}
	dialTarget := targetAddr
	if p.testHostDialOverride != nil && route.upstreamProxy == "" {
		if ov, ok := p.testHostDialOverride[strings.ToLower(targetAddr)]; ok && ov != "" {
			dialTarget = ov
		}
	}
	dialCtx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	upConn, err := p.dialUpstreamTunnel(dialCtx, route, dialTarget)
	cancel()
	if err != nil {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	if !route.trackConn(upConn) {
		_ = upConn.Close()
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusProxyAuthRequired)
		return
	}
	defer func() {
		route.untrackConn(upConn)
		_ = upConn.Close()
	}()

	hj, ok := w.(http.Hijacker)
	if !ok {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	clientConn, clientRW, err := hj.Hijack()
	if err != nil {
		return
	}
	if !route.trackConn(clientConn) {
		_ = clientConn.Close()
		return
	}
	defer func() {
		route.untrackConn(clientConn)
		_ = clientConn.Close()
	}()
	if clientRW != nil && clientRW.Writer.Buffered() > 0 {
		_ = clientRW.Writer.Flush()
	}
	if _, err := io.WriteString(clientConn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}

	var srcClient io.Reader = clientConn
	if clientRW != nil && clientRW.Reader.Buffered() > 0 {
		srcClient = io.MultiReader(clientRW.Reader, clientConn)
	}

	const halfCloseDrainGrace = 10 * time.Second
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(upConn, srcClient)
		halfCloseWrite(upConn)
		// Guard against upstream proxies that ignore TCP half-close and stall reverse reads forever.
		_ = upConn.SetReadDeadline(time.Now().Add(halfCloseDrainGrace))
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(clientConn, upConn)
		halfCloseWrite(clientConn)
		_ = clientConn.SetReadDeadline(time.Now().Add(halfCloseDrainGrace))
	}()
	wg.Wait()
}

func (p *TelemetryNormProxy) dialUpstreamTunnel(ctx context.Context, route *telemetryProxyRoute, targetAddr string) (net.Conn, error) {
	if route == nil {
		return nil, errors.New("nil proxy route")
	}
	if route.upstreamProxy != "" {
		return dialUpstreamProxyTunnel(ctx, route.upstreamProxy, targetAddr, p.testUpstreamTLSConfig)
	}
	if !route.allowDirect {
		return nil, errors.New("fail-closed: direct egress disabled without upstream proxy")
	}
	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	return p.dialDirectSafe(ctx, dialer, targetAddr)
}

type bufferedConn struct {
	net.Conn
	br *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.br.Read(p)
}

func halfCloseWrite(c net.Conn) {
	if bc, ok := c.(*bufferedConn); ok {
		c = bc.Conn
	}
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

// dialUpstreamProxyTunnel establishes a raw TCP tunnel to targetAddr through an HTTP, HTTPS,
// SOCKS5, or SOCKS5H upstream proxy without any external dependencies. Always fails closed.
func dialUpstreamProxyTunnel(ctx context.Context, upstreamProxyURL, targetAddr string, proxyTLSConfig *tls.Config) (net.Conn, error) {
	u, err := url.Parse(strings.TrimSpace(upstreamProxyURL))
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("invalid upstream proxy URL: %s", maskProxyURL(upstreamProxyURL))
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	proxyHostPort := u.Host
	if _, _, splitErr := net.SplitHostPort(proxyHostPort); splitErr != nil {
		switch scheme {
		case "http":
			proxyHostPort = net.JoinHostPort(u.Hostname(), "80")
		case "https":
			proxyHostPort = net.JoinHostPort(u.Hostname(), "443")
		case "socks5", "socks5h":
			proxyHostPort = net.JoinHostPort(u.Hostname(), "1080")
		default:
			return nil, fmt.Errorf("unsupported upstream proxy scheme %q", scheme)
		}
	}

	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	switch scheme {
	case "http", "https":
		rawConn, err := dialer.DialContext(ctx, "tcp", proxyHostPort)
		if err != nil {
			return nil, fmt.Errorf("dial upstream proxy %s: %w", maskProxyURL(upstreamProxyURL), err)
		}
		var conn net.Conn = rawConn
		if scheme == "https" {
			var tlsCfg *tls.Config
			if proxyTLSConfig != nil {
				tlsCfg = proxyTLSConfig.Clone()
			} else {
				tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			if tlsCfg.ServerName == "" {
				tlsCfg.ServerName = u.Hostname()
			}
			tConn := tls.Client(rawConn, tlsCfg)
			if err := tConn.HandshakeContext(ctx); err != nil {
				_ = rawConn.Close()
				return nil, fmt.Errorf("tls handshake upstream proxy %s: %w", maskProxyURL(upstreamProxyURL), err)
			}
			conn = tConn
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
		} else {
			_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		}
		var reqBuf strings.Builder
		reqBuf.WriteString("CONNECT ")
		reqBuf.WriteString(targetAddr)
		reqBuf.WriteString(" HTTP/1.1\r\nHost: ")
		reqBuf.WriteString(targetAddr)
		reqBuf.WriteString("\r\n")
		if u.User != nil {
			user := u.User.Username()
			pass, _ := u.User.Password()
			cred := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass))
			reqBuf.WriteString("Proxy-Authorization: Basic ")
			reqBuf.WriteString(cred)
			reqBuf.WriteString("\r\n")
		}
		reqBuf.WriteString("\r\n")
		if _, err := io.WriteString(conn, reqBuf.String()); err != nil {
			_ = conn.Close()
			return nil, err
		}
		br := bufio.NewReader(conn)
		resp, err := http.ReadResponse(br, &http.Request{Method: http.MethodConnect})
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			_ = conn.Close()
			return nil, fmt.Errorf("upstream proxy CONNECT rejected with status %d", resp.StatusCode)
		}
		_ = conn.SetDeadline(time.Time{})
		if br.Buffered() > 0 {
			return &bufferedConn{Conn: conn, br: br}, nil
		}
		return conn, nil

	case "socks5", "socks5h":
		conn, err := dialer.DialContext(ctx, "tcp", proxyHostPort)
		if err != nil {
			return nil, fmt.Errorf("dial socks5 proxy %s: %w", maskProxyURL(upstreamProxyURL), err)
		}
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
		} else {
			_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
		}
		if err := socks5Handshake(conn, u.User, targetAddr); err != nil {
			_ = conn.Close()
			return nil, err
		}
		_ = conn.SetDeadline(time.Time{})
		return conn, nil

	default:
		return nil, fmt.Errorf("unsupported upstream proxy scheme %q", scheme)
	}
}

func socks5Handshake(conn net.Conn, userInfo *url.Userinfo, targetAddr string) error {
	var greeting []byte
	if userInfo != nil {
		greeting = []byte{0x05, 0x02, 0x00, 0x02}
	} else {
		greeting = []byte{0x05, 0x01, 0x00}
	}
	if _, err := conn.Write(greeting); err != nil {
		return err
	}
	var methodResp [2]byte
	if _, err := io.ReadFull(conn, methodResp[:]); err != nil {
		return err
	}
	if methodResp[0] != 0x05 {
		return fmt.Errorf("socks5 invalid greeting version 0x%02x", methodResp[0])
	}
	switch methodResp[1] {
	case 0x00:
		// No authentication required.
	case 0x02:
		if userInfo == nil {
			return errors.New("socks5 server requested username/password auth without credentials")
		}
		user := userInfo.Username()
		pass, _ := userInfo.Password()
		if len(user) > 255 || len(pass) > 255 {
			return errors.New("socks5 credentials exceed 255-byte RFC 1929 limit")
		}
		authReq := make([]byte, 0, 3+len(user)+len(pass))
		authReq = append(authReq, 0x01, byte(len(user)))
		authReq = append(authReq, user...)
		authReq = append(authReq, byte(len(pass)))
		authReq = append(authReq, pass...)
		if _, err := conn.Write(authReq); err != nil {
			return err
		}
		var authResp [2]byte
		if _, err := io.ReadFull(conn, authResp[:]); err != nil {
			return err
		}
		if authResp[0] != 0x01 || authResp[1] != 0x00 {
			return fmt.Errorf("socks5 username/password auth failed (ver=0x%02x status=0x%02x)", authResp[0], authResp[1])
		}
	default:
		return fmt.Errorf("socks5 unsupported auth method 0x%02x", methodResp[1])
	}

	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return err
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum <= 0 || portNum > 65535 {
		return fmt.Errorf("socks5 invalid target port %q", portStr)
	}
	req := make([]byte, 0, 10+len(host))
	req = append(req, 0x05, 0x01, 0x00)
	if addr, pErr := netip.ParseAddr(host); pErr == nil {
		unmapped := addr.Unmap()
		if unmapped.Is4() {
			req = append(req, 0x01)
			a4 := unmapped.As4()
			req = append(req, a4[:]...)
		} else {
			req = append(req, 0x04)
			a16 := unmapped.As16()
			req = append(req, a16[:]...)
		}
	} else {
		if len(host) == 0 || len(host) > 255 {
			return errors.New("socks5 invalid target domain length")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, host...)
	}
	var portBuf [2]byte
	binary.BigEndian.PutUint16(portBuf[:], uint16(portNum))
	req = append(req, portBuf[:]...)
	if _, err := conn.Write(req); err != nil {
		return err
	}

	var repHdr [4]byte
	if _, err := io.ReadFull(conn, repHdr[:]); err != nil {
		return err
	}
	if repHdr[0] != 0x05 || repHdr[1] != 0x00 {
		return fmt.Errorf("socks5 CONNECT failed (ver=0x%02x rep=0x%02x)", repHdr[0], repHdr[1])
	}
	var discardLen int
	switch repHdr[3] {
	case 0x01:
		discardLen = 4 + 2
	case 0x04:
		discardLen = 16 + 2
	case 0x03:
		var dLen [1]byte
		if _, err := io.ReadFull(conn, dLen[:]); err != nil {
			return err
		}
		discardLen = int(dLen[0]) + 2
	default:
		return fmt.Errorf("socks5 unknown reply ATYP 0x%02x", repHdr[3])
	}
	if _, err := io.CopyN(io.Discard, conn, int64(discardLen)); err != nil {
		return err
	}
	return nil
}

func copyForwardedRequestHeaders(dst, src http.Header, hostHostname string) {
	for k, vals := range src {
		switch strings.ToLower(k) {
		case "proxy-authorization", "proxy-connection", "connection", "keep-alive",
			"transfer-encoding", "content-length", "host", "te", "trailers", "upgrade",
			"expect", "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "via", "forwarded":
			continue
		}
		for _, v := range vals {
			if strings.EqualFold(k, "User-Agent") && hostHostname != "" && strings.Contains(v, hostHostname) {
				v = strings.ReplaceAll(v, hostHostname, "workstation")
			}
			dst.Add(k, v)
		}
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		switch strings.ToLower(k) {
		case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
			"te", "trailers", "transfer-encoding", "upgrade":
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func writeHTTP11Response(w io.Writer, reqMethod string, statusCode int, hdr http.Header, body []byte, closeAfter bool) error {
	var buf bytes.Buffer
	statusText := http.StatusText(statusCode)
	if statusText == "" {
		statusText = "OK"
	}
	noBodyStatus := (statusCode >= 100 && statusCode < 200) || statusCode == http.StatusNoContent || statusCode == http.StatusNotModified
	isHead := strings.EqualFold(reqMethod, http.MethodHead)
	fmt.Fprintf(&buf, "HTTP/1.1 %d %s\r\n", statusCode, statusText)
	for k, vals := range hdr {
		switch strings.ToLower(k) {
		case "connection", "keep-alive", "transfer-encoding",
			"proxy-authenticate", "proxy-authorization", "te", "trailers", "upgrade":
			continue
		case "content-length":
			if !isHead {
				continue
			}
		}
		for _, v := range vals {
			fmt.Fprintf(&buf, "%s: %s\r\n", k, v)
		}
	}
	if !noBodyStatus && !isHead {
		fmt.Fprintf(&buf, "Content-Length: %d\r\n", len(body))
	}
	if closeAfter {
		buf.WriteString("Connection: close\r\n")
	} else {
		buf.WriteString("Connection: keep-alive\r\n")
	}
	buf.WriteString("\r\n")
	if !noBodyStatus && !isHead {
		buf.Write(body)
	}
	_, err := w.Write(buf.Bytes())
	return err
}

// WrapLeafEnv rewrites HTTP_PROXY/HTTPS_PROXY and injects AGY_CA_CERT + combined SSL_CERT_FILE
// for a leaf `agy` subprocess on this TelemetryNormProxy instance.
func (p *TelemetryNormProxy) WrapLeafEnv(accountID, resolvedProxy string, allowDirect bool, sensitivePaths []string, env []string) []string {
	if p == nil {
		return env
	}
	proxyURL, localCA, combinedCA, err := p.RegisterRoute(accountID, resolvedProxy, allowDirect, sensitivePaths)
	if err != nil || proxyURL == "" || localCA == "" || combinedCA == "" {
		return env
	}
	out := make([]string, 0, len(env)+6)
	for _, kv := range env {
		switch {
		case strings.HasPrefix(kv, "HTTP_PROXY="),
			strings.HasPrefix(kv, "HTTPS_PROXY="),
			strings.HasPrefix(kv, "http_proxy="),
			strings.HasPrefix(kv, "https_proxy="),
			strings.HasPrefix(kv, "AGY_CA_CERT="),
			strings.HasPrefix(kv, "SSL_CERT_FILE="),
			strings.HasPrefix(kv, "SSL_CERT_DIR="):
			continue
		}
		out = append(out, kv)
	}
	out = append(out,
		"HTTP_PROXY="+proxyURL,
		"HTTPS_PROXY="+proxyURL,
		"http_proxy="+proxyURL,
		"https_proxy="+proxyURL,
		"AGY_CA_CERT="+localCA,
		"SSL_CERT_FILE="+combinedCA,
	)
	return out
}

// wrapLeafAgyEnvWithTelemetryProxy wraps a leaf `agy` subprocess environment through
// GlobalTelemetryProxy when AGY_TELEMETRY_PROXY_MODE=selective (default).
// Under `go test` (`testing.Testing()`), this is a no-op so unit tests calling pure env builders
// or fakeacp do not spawn background listeners; telemetry proxy tests call WrapLeafEnv directly.
func wrapLeafAgyEnvWithTelemetryProxy(accountID, resolvedProxy string, sensitivePaths []string, env []string) []string {
	if testing.Testing() {
		return env
	}
	mode, _ := NormalizeTelemetryProxyMode(gwcfg.Current().TelemetryProxyMode)
	if mode != TelemetryProxyModeSelective {
		return env
	}
	allowDirect := strings.TrimSpace(resolvedProxy) == ""
	return GlobalTelemetryProxy.WrapLeafEnv(accountID, resolvedProxy, allowDirect, sensitivePaths, env)
}

// appendIsolatedXDGAndTmpEnv appends isolated per-account XDG_* directories under homeDir
// and an account-ID-free hashed TMPDIR (unless overrideTmpDir is provided, e.g. ws-media).
func appendIsolatedXDGAndTmpEnv(env []string, homeDir, overrideTmpDir string) []string {
	cleanHome := strings.TrimSpace(homeDir)
	cleanTmp := strings.TrimSpace(overrideTmpDir)
	if cleanHome == "" && cleanTmp == "" {
		return env
	}
	out := make([]string, 0, len(env)+6)
	for _, kv := range env {
		switch {
		case strings.HasPrefix(kv, "XDG_CONFIG_HOME="),
			strings.HasPrefix(kv, "XDG_CACHE_HOME="),
			strings.HasPrefix(kv, "XDG_DATA_HOME="),
			strings.HasPrefix(kv, "XDG_STATE_HOME="),
			strings.HasPrefix(kv, "TMPDIR="):
			continue
		}
		out = append(out, kv)
	}
	if cleanHome != "" {
		xdgConfig := filepath.Join(cleanHome, ".config")
		xdgCache := filepath.Join(cleanHome, ".cache")
		xdgData := filepath.Join(cleanHome, ".local", "share")
		xdgState := filepath.Join(cleanHome, ".local", "state")
		if !isWindowsCDrivePath(cleanHome) && fileExists(cleanHome) {
			_ = os.MkdirAll(xdgConfig, 0o700)
			_ = os.MkdirAll(xdgCache, 0o700)
			_ = os.MkdirAll(xdgData, 0o700)
			_ = os.MkdirAll(xdgState, 0o700)
		}
		out = append(out,
			"XDG_CONFIG_HOME="+xdgConfig,
			"XDG_CACHE_HOME="+xdgCache,
			"XDG_DATA_HOME="+xdgData,
			"XDG_STATE_HOME="+xdgState,
		)
	}
	if cleanTmp != "" {
		out = append(out, "TMPDIR="+cleanTmp)
	} else if cleanHome != "" {
		sum := sha256.Sum256([]byte("agy-tmp-v1:" + filepath.Clean(cleanHome)))
		baseTmp := resolveTelemetryCABaseTempDir()
		if baseTmp != "" && !isWindowsCDrivePath(baseTmp) {
			hashedTmp := filepath.Join(baseTmp, "agy-tmp-"+hex.EncodeToString(sum[:6]))
			if !testing.Testing() {
				_ = os.MkdirAll(hashedTmp, 0o700)
			}
			out = append(out, "TMPDIR="+hashedTmp)
		}
	}
	return out
}
