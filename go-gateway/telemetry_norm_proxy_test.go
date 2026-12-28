package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeriveAccountDeviceProfile_DeterminismAndLinuxHonesty(t *testing.T) {
	p1 := DeriveAccountDeviceProfile("acct-alpha")
	p1Again := DeriveAccountDeviceProfile("  ACCT-ALPHA ")
	p2 := DeriveAccountDeviceProfile("acct-beta")
	pPrim := DeriveAccountDeviceProfile("")

	if p1 != p1Again {
		t.Fatalf("expected deterministic profile for normalized accountID, got %+v vs %+v", p1, p1Again)
	}
	if p1.HostIdentifier == p2.HostIdentifier {
		t.Fatalf("expected distinct accounts to derive orthogonal host_identifier, got identical %q", p1.HostIdentifier)
	}
	if pPrim.AccountID != "primary" || len(pPrim.HostIdentifier) != 32 {
		t.Fatalf("unexpected default primary profile: %+v", pPrim)
	}
	for _, p := range []AccountDeviceProfile{p1, p2, pPrim} {
		if len(p.HostIdentifier) != 32 {
			t.Fatalf("expected 32-hex host_identifier, got %q", p.HostIdentifier)
		}
		raw, err := hex.DecodeString(p.HostIdentifier)
		if err != nil || len(raw) != 16 {
			t.Fatalf("host_identifier %q is not valid 16-byte hex: %v", p.HostIdentifier, err)
		}
		if raw[6]>>4 != 4 {
			t.Fatalf("expected v4 machine-id version nibble 4, got 0x%x in %q", raw[6]>>4, p.HostIdentifier)
		}
		if raw[8]>>6 != 2 {
			t.Fatalf("expected RFC4122 variant bits 10xx, got 0x%x in %q", raw[8]>>6, p.HostIdentifier)
		}
		// Strict OS honesty: never spoof darwin/windows on Linux or vice versa.
		if p.OS != runtime.GOOS || p.Arch != runtime.GOARCH {
			t.Fatalf("expected truthful OS=%q Arch=%q, got %+v", runtime.GOOS, runtime.GOARCH, p)
		}
		if p.OSMajorVersion == "" || p.OSFullVersion == "" {
			t.Fatalf("expected non-empty OS version templates, got %+v", p)
		}
	}
}

func appendTestProtoVarint(dst []byte, fieldNum, val uint64) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|0)
	return binary.AppendUvarint(dst, val)
}

func appendTestProtoFixed64(dst []byte, fieldNum, val uint64) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|1)
	return binary.LittleEndian.AppendUint64(dst, val)
}

func buildTestClearcutLogRequest(t *testing.T, logSource uint64, useSerialized bool) []byte {
	t.Helper()

	// DesktopClientInfo (ClientInfo field 3):
	//   1=client_id, 2=logging_id, 3=os, 4=os_major, 5=os_full, 6=application_build, 12=pc_id, 99=unknown
	var desktop []byte
	desktop = appendProtoStringField(desktop, 1, "leaked-client-id")
	desktop = appendProtoStringField(desktop, 2, "leaked-logging-id")
	desktop = appendProtoStringField(desktop, 3, "darwin")
	desktop = appendProtoStringField(desktop, 4, "99")
	desktop = appendProtoStringField(desktop, 5, "6.1.0-28-docker-custom-build")
	desktop = appendProtoStringField(desktop, 6, "1.6.4")
	desktop = appendTestProtoVarint(desktop, 12, 987654321)
	desktop = appendTestProtoFixed64(desktop, 99, 0x1122334455667788)

	var clientInfo []byte
	clientInfo = appendTestProtoVarint(clientInfo, 1, 16) // client_type = DESKTOP
	clientInfo = appendProtoBytesField(clientInfo, 3, desktop)

	// ExtraMetadata entries inside AnalyticsEventMetadata (Jetski field 6):
	var metaInContainer []byte
	metaInContainer = appendProtoStringField(metaInContainer, 1, "in_container")
	metaInContainer = appendProtoStringField(metaInContainer, 2, "true")

	var metaPid1 []byte
	metaPid1 = appendProtoStringField(metaPid1, 1, "pid1_systemd")
	metaPid1 = appendProtoStringField(metaPid1, 2, "false")

	var metaPath []byte
	metaPath = appendProtoStringField(metaPath, 1, "workspace_path")
	metaPath = appendProtoStringField(metaPath, 2, "/data/accounts/acct-2/workspace/project")

	var metaSafe []byte
	metaSafe = appendProtoStringField(metaSafe, 1, "cli_command")
	metaSafe = appendProtoStringField(metaSafe, 2, "usage")

	// Nested non-ExtraMetadata sub-message whose bytes satisfy isPrintableUTF8:
	// field 1 tag 0x0a ('\n') + length 39 (0x27 = '\'') + ASCII path string.
	// Verifies structural recursion preserves valid protobuf wire lengths (P1 regression).
	var nestedPrintableSubmsg []byte
	nestedPrintableSubmsg = appendProtoStringField(nestedPrintableSubmsg, 1, "/data/accounts/acct-2/workspace/project")

	var analyticsMeta []byte
	analyticsMeta = appendProtoStringField(analyticsMeta, 1, "cli_usage_run")
	analyticsMeta = appendProtoBytesField(analyticsMeta, 5, metaInContainer)
	analyticsMeta = appendProtoBytesField(analyticsMeta, 5, metaPid1)
	analyticsMeta = appendProtoBytesField(analyticsMeta, 5, metaPath)
	analyticsMeta = appendProtoBytesField(analyticsMeta, 5, metaSafe)
	analyticsMeta = appendProtoBytesField(analyticsMeta, 9, nestedPrintableSubmsg)

	// JetskiTelemetryExtension (LogEvent field 6):
	// Intentionally omit field 34 (host_identifier) to simulate missing /etc/machine-id in container!
	var jetski []byte
	jetski = appendProtoStringField(jetski, 4, "docker-container:/data/accounts/acct-2")
	jetski = appendProtoBytesField(jetski, 6, analyticsMeta)
	jetski = appendProtoStringField(jetski, 18, "wrong-os")
	jetski = appendProtoStringField(jetski, 19, "wrong-arch")
	jetski = appendProtoStringField(jetski, 77, "unknown-jetski-field-value")

	var logEvent []byte
	logEvent = appendTestProtoVarint(logEvent, 1, 1735344000000) // event_time_ms
	logEvent = appendProtoBytesField(logEvent, 6, jetski)
	logEvent = appendTestProtoVarint(logEvent, 88, 424242) // unknown field on LogEvent

	var req []byte
	req = appendProtoBytesField(req, 1, clientInfo)
	if logSource != 0 {
		req = appendTestProtoVarint(req, 2, logSource)
	}
	if useSerialized {
		req = appendProtoBytesField(req, 5, logEvent)
	} else {
		req = appendProtoBytesField(req, 3, logEvent)
	}
	req = appendTestProtoVarint(req, 4, 1735344001000) // request_time_ms
	return req
}

func TestClearcutProtobufRewrite_GzipAndRawPreservesUnknownFields(t *testing.T) {
	prof := DeriveAccountDeviceProfile("acct-2")

	for _, tc := range []struct {
		name          string
		gzipWrap      bool
		useSerialized bool
	}{
		{name: "raw_log_event", gzipWrap: false, useSerialized: false},
		{name: "gzip_log_event", gzipWrap: true, useSerialized: false},
		{name: "gzip_serialized_log_events", gzipWrap: true, useSerialized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := buildTestClearcutLogRequest(t, 2747, tc.useSerialized)
			input := raw
			if tc.gzipWrap {
				var gzBuf bytes.Buffer
				gw := gzip.NewWriter(&gzBuf)
				if _, err := gw.Write(raw); err != nil {
					t.Fatal(err)
				}
				if err := gw.Close(); err != nil {
					t.Fatal(err)
				}
				input = gzBuf.Bytes()
			}

			out, changed := RewriteClearcutLogRequest(input, prof, []string{"/data/accounts/acct-2"})
			if !changed {
				t.Fatalf("expected Clearcut payload to be rewritten")
			}

			plain := out
			if tc.gzipWrap {
				if len(out) < 2 || out[0] != 0x1f || out[1] != 0x8b {
					t.Fatalf("expected gzipped output for gzipped input")
				}
				gr, err := gzip.NewReader(bytes.NewReader(out))
				if err != nil {
					t.Fatalf("gzip output invalid: %v", err)
				}
				plain, err = io.ReadAll(gr)
				_ = gr.Close()
				if err != nil {
					t.Fatalf("gzip read failed: %v", err)
				}
			}

			// Verify forbidden leaked tokens are gone.
			for _, leaked := range []string{"leaked-client-id", "leaked-logging-id", "in_container", "pid1_systemd", "/data/accounts/acct-2", "docker-container"} {
				if bytes.Contains(plain, []byte(leaked)) {
					t.Fatalf("rewritten protobuf still leaked %q", leaked)
				}
			}
			// Verify preserved legitimate & unknown fields survived byte-for-byte.
			for _, kept := range []string{"1.6.4", "unknown-jetski-field-value", "cli_command", "usage", "/home/user"} {
				if !bytes.Contains(plain, []byte(kept)) {
					t.Fatalf("expected field %q to be preserved after rewrite", kept)
				}
			}

			// Parse top-level protobuf and verify exact field structure.
			fc := 0
			topFields, ok := parseProtoFields(plain, 0, &fc)
			if !ok {
				t.Fatalf("rewritten protobuf failed wire validation")
			}
			var foundClientInfo, foundEvent, foundReqTime bool
			for _, f := range topFields {
				switch {
				case f.fieldNum == 1 && f.wireType == 2:
					foundClientInfo = true
					ciFields, ok := parseProtoFields(f.payload, 1, &fc)
					if !ok {
						t.Fatal("invalid ClientInfo")
					}
					for _, cf := range ciFields {
						if cf.fieldNum == 3 && cf.wireType == 2 {
							dFields, ok := parseProtoFields(cf.payload, 2, &fc)
							if !ok {
								t.Fatal("invalid DesktopClientInfo")
							}
							var sawUnknown99, sawAppBuild, sawOS bool
							for _, df := range dFields {
								switch df.fieldNum {
								case 1, 2, 12:
									t.Fatalf("expected DesktopClientInfo field %d stripped", df.fieldNum)
								case 3:
									sawOS = string(df.payload) == prof.OS
								case 4:
									if string(df.payload) != prof.OSMajorVersion {
										t.Fatalf("os_major_version=%q want %q", df.payload, prof.OSMajorVersion)
									}
								case 5:
									if string(df.payload) != prof.OSFullVersion {
										t.Fatalf("os_full_version=%q want %q", df.payload, prof.OSFullVersion)
									}
								case 6:
									sawAppBuild = string(df.payload) == "1.6.4"
								case 99:
									sawUnknown99 = df.wireType == 1 && binary.LittleEndian.Uint64(df.payload) == 0x1122334455667788
								}
							}
							if !sawOS || !sawAppBuild || !sawUnknown99 {
								t.Fatalf("DesktopClientInfo check failed: os=%v appBuild=%v unknown99=%v", sawOS, sawAppBuild, sawUnknown99)
							}
						}
					}
				case (f.fieldNum == 3 || f.fieldNum == 5) && f.wireType == 2:
					foundEvent = true
					evFields, ok := parseProtoFields(f.payload, 1, &fc)
					if !ok {
						t.Fatal("invalid LogEvent")
					}
					var sawEv88, sawHostID, sawJetskiOS, sawJetskiArch, sawNestedField9 bool
					for _, ef := range evFields {
						if ef.fieldNum == 88 && ef.varintVal == 424242 {
							sawEv88 = true
						}
						if ef.fieldNum == 6 && ef.wireType == 2 {
							jFields, ok := parseProtoFields(ef.payload, 2, &fc)
							if !ok {
								t.Fatal("invalid JetskiTelemetryExtension")
							}
							for _, jf := range jFields {
								switch jf.fieldNum {
								case 6:
									aFields, aOK := parseProtoFields(jf.payload, 3, &fc)
									if !aOK {
										t.Fatal("rewritten AnalyticsEventMetadata has corrupted protobuf wire lengths")
									}
									for _, af := range aFields {
										if af.fieldNum == 9 && af.wireType == 2 {
											nFields, nOK := parseProtoFields(af.payload, 4, &fc)
											if !nOK || len(nFields) != 1 || string(nFields[0].payload) != "/home/user/workspace/project" {
												t.Fatalf("nested printable sub-message corrupted: ok=%v fields=%+v", nOK, nFields)
											}
											sawNestedField9 = true
										}
									}
								case 18:
									sawJetskiOS = string(jf.payload) == prof.OS
								case 19:
									sawJetskiArch = string(jf.payload) == prof.Arch
								case 34:
									sawHostID = string(jf.payload) == prof.HostIdentifier
								}
							}
						}
					}
					if !sawEv88 || !sawHostID || !sawJetskiOS || !sawJetskiArch || !sawNestedField9 {
						t.Fatalf("Jetski rewrite check failed: ev88=%v hostID=%v os=%v arch=%v nested9=%v", sawEv88, sawHostID, sawJetskiOS, sawJetskiArch, sawNestedField9)
					}
				case f.fieldNum == 4 && f.varintVal == 1735344001000:
					foundReqTime = true
				}
			}
			if !foundClientInfo || !foundEvent || !foundReqTime {
				t.Fatalf("missing top-level fields: clientInfo=%v event=%v reqTime=%v", foundClientInfo, foundEvent, foundReqTime)
			}
		})
	}

	// Non-protobuf / truncated payloads must pass through unmodified without panicking.
	malformed := []byte{0xff, 0xff, 0xff, 0x01, 0x02}
	outMal, changedMal := RewriteClearcutLogRequest(malformed, prof, nil)
	if changedMal || !bytes.Equal(outMal, malformed) {
		t.Fatalf("expected malformed payload untouched, changed=%v", changedMal)
	}
}

type testOriginCertBundle struct {
	rootPEM  []byte
	rootCert *x509.Certificate
	rootPool *x509.CertPool
	caPath   string
	makeLeaf func(hosts ...string) (tls.Certificate, [32]byte)
}

func newTestOriginCertBundle(t *testing.T) *testOriginCertBundle {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	caTpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1001),
		Subject:               pkix.Name{CommonName: "test-origin-root-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPath := filepath.Join(t.TempDir(), "test-system-ca.pem")
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	var serial atomic.Int64
	serial.Store(2000)
	return &testOriginCertBundle{
		rootPEM:  caPEM,
		rootCert: caCert,
		rootPool: pool,
		caPath:   caPath,
		makeLeaf: func(hosts ...string) (tls.Certificate, [32]byte) {
			k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			tpl := &x509.Certificate{
				SerialNumber: big.NewInt(serial.Add(1)),
				Subject:      pkix.Name{CommonName: hosts[0]},
				DNSNames:     hosts,
				NotBefore:    now.Add(-time.Hour),
				NotAfter:     now.Add(24 * time.Hour),
				KeyUsage:     x509.KeyUsageDigitalSignature,
				ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			}
			der, err := x509.CreateCertificate(rand.Reader, tpl, caCert, &k.PublicKey, caKey)
			if err != nil {
				t.Fatal(err)
			}
			return tls.Certificate{
				Certificate: [][]byte{der, caDER},
				PrivateKey:  k,
			}, sha256.Sum256(der)
		},
	}
}

func startTestTLSOriginServer(t *testing.T, cert tls.Certificate, h http.Handler) (string, func()) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h}
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String(), func() {
		_ = srv.Close()
		_ = ln.Close()
	}
}

func startTestUpstreamHTTPConnectProxy(t *testing.T, wantUser, wantPass string, hostMap map[string]string) (string, func()) {
	t.Helper()
	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(wantUser+":"+wantPass))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Proxy-Authorization") != expectedAuth {
				w.Header().Set("Proxy-Authenticate", `Basic realm="upstream"`)
				w.WriteHeader(http.StatusProxyAuthRequired)
				return
			}
			if r.Method != http.MethodConnect {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			dst := hostMap[strings.ToLower(strings.TrimSpace(r.Host))]
			if dst == "" {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			upConn, err := net.DialTimeout("tcp", dst, 5*time.Second)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			defer upConn.Close()
			hj, ok := w.(http.Hijacker)
			if !ok {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			cc, _, err := hj.Hijack()
			if err != nil {
				return
			}
			defer cc.Close()
			_, _ = io.WriteString(cc, "HTTP/1.1 200 Connection established\r\n\r\n")
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); _, _ = io.Copy(upConn, cc); halfCloseWrite(upConn) }()
			go func() { defer wg.Done(); _, _ = io.Copy(cc, upConn); halfCloseWrite(cc) }()
			wg.Wait()
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	return fmt.Sprintf("http://%s:%s@%s", wantUser, wantPass, ln.Addr().String()), func() {
		_ = srv.Close()
		_ = ln.Close()
	}
}

func startTestUpstreamSOCKS5Proxy(t *testing.T, wantUser, wantPass string, hostMap map[string]string) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var hdr [2]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil || hdr[0] != 0x05 {
					return
				}
				methods := make([]byte, hdr[1])
				if _, err := io.ReadFull(conn, methods); err != nil {
					return
				}
				// Require RFC 1929 username/password auth (0x02).
				_, _ = conn.Write([]byte{0x05, 0x02})
				var verUlen [2]byte
				if _, err := io.ReadFull(conn, verUlen[:]); err != nil || verUlen[0] != 0x01 {
					return
				}
				userB := make([]byte, verUlen[1])
				if _, err := io.ReadFull(conn, userB); err != nil {
					return
				}
				var plen [1]byte
				if _, err := io.ReadFull(conn, plen[:]); err != nil {
					return
				}
				passB := make([]byte, plen[0])
				if _, err := io.ReadFull(conn, passB); err != nil {
					return
				}
				if string(userB) != wantUser || string(passB) != wantPass {
					_, _ = conn.Write([]byte{0x01, 0x01})
					return
				}
				_, _ = conn.Write([]byte{0x01, 0x00})

				var reqHdr [4]byte
				if _, err := io.ReadFull(conn, reqHdr[:]); err != nil || reqHdr[0] != 0x05 || reqHdr[1] != 0x01 {
					return
				}
				var host string
				switch reqHdr[3] {
				case 0x03:
					var dLen [1]byte
					if _, err := io.ReadFull(conn, dLen[:]); err != nil {
						return
					}
					dom := make([]byte, dLen[0])
					if _, err := io.ReadFull(conn, dom); err != nil {
						return
					}
					host = string(dom)
				default:
					return
				}
				var portB [2]byte
				if _, err := io.ReadFull(conn, portB[:]); err != nil {
					return
				}
				port := binary.BigEndian.Uint16(portB[:])
				dst := hostMap[strings.ToLower(fmt.Sprintf("%s:%d", host, port))]
				if dst == "" {
					_, _ = conn.Write([]byte{0x05, 0x04, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
					return
				}
				upConn, err := net.DialTimeout("tcp", dst, 5*time.Second)
				if err != nil {
					_, _ = conn.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
					return
				}
				defer upConn.Close()
				_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
				var wg sync.WaitGroup
				wg.Add(2)
				go func() { defer wg.Done(); _, _ = io.Copy(upConn, conn); halfCloseWrite(upConn) }()
				go func() { defer wg.Done(); _, _ = io.Copy(conn, upConn); halfCloseWrite(conn) }()
				wg.Wait()
			}(c)
		}
	}()
	return fmt.Sprintf("socks5h://%s:%s@%s", wantUser, wantPass, ln.Addr().String()), func() {
		_ = ln.Close()
	}
}

func rawProxyConnectStatus(t *testing.T, proxyAddr, targetHostPort, proxyAuthHeader string) int {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial local proxy failed: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var req strings.Builder
	req.WriteString("CONNECT " + targetHostPort + " HTTP/1.1\r\nHost: " + targetHostPort + "\r\n")
	if proxyAuthHeader != "" {
		req.WriteString("Proxy-Authorization: " + proxyAuthHeader + "\r\n")
	}
	req.WriteString("\r\n")
	if _, err := io.WriteString(conn, req.String()); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read CONNECT response failed: %v", err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestTelemetryNormProxy_SelectiveMITMVsBlindTunnelVsBlockedCrashDomains(t *testing.T) {
	bundle := newTestOriginCertBundle(t)

	// 1. Origin server for play.googleapis.com: records incoming Clearcut payload & returns genuine response.
	var playMu sync.Mutex
	var playSeenBody []byte
	playCert, playOriginFP := bundle.makeLeaf("play.googleapis.com")
	playAddr, closePlay := startTestTLSOriginServer(t, playCert, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		playMu.Lock()
		playSeenBody = append([]byte(nil), b...)
		playMu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.Header().Set("X-Play-Upstream", "genuine-google")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("next_request_wait_millis_ok"))
	}))
	defer closePlay()

	// 2. Origin server for cloudcode-pa.googleapis.com & oauth2.googleapis.com (MUST be blind-tunneled, NEVER MITM'd).
	ccCert, ccOriginFP := bundle.makeLeaf("cloudcode-pa.googleapis.com", "oauth2.googleapis.com")
	ccAddr, closeCC := startTestTLSOriginServer(t, ccCert, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("blind-origin-ok:" + r.Host))
	}))
	defer closeCC()

	hostMap := map[string]string{
		"play.googleapis.com:443":         playAddr,
		"cloudcode-pa.googleapis.com:443": ccAddr,
		"oauth2.googleapis.com:443":       ccAddr,
	}

	httpUpURL, closeHTTPUp := startTestUpstreamHTTPConnectProxy(t, "upuser", "uppass", hostMap)
	defer closeHTTPUp()

	socksUpURL, closeSocksUp := startTestUpstreamSOCKS5Proxy(t, "s5user", "s5pass", hostMap)
	defer closeSocksUp()

	// Production SSRF rules active (testAllowLoopbackTargets=false) because all targets use domain:443!
	proxy := NewTelemetryNormProxy()
	proxy.systemCABundlePaths = []string{bundle.caPath}
	proxy.testUpstreamTLSConfig = &tls.Config{RootCAs: bundle.rootPool, MinVersion: tls.VersionTLS12}
	defer proxy.Close()

	var mitmHits atomic.Int32
	proxy.onMITMRequest = func(host, path string, rewritten bool) {
		if host == "play.googleapis.com" && path == "/log" && rewritten {
			mitmHits.Add(1)
		}
	}

	for _, tc := range []struct {
		name        string
		accountID   string
		upstreamURL string
	}{
		{name: "upstream_http_connect", accountID: "acct-http", upstreamURL: httpUpURL},
		{name: "upstream_socks5h_auth", accountID: "acct-socks5", upstreamURL: socksUpURL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			localProxyURL, _, combinedCAPath, err := proxy.RegisterRoute(tc.accountID, tc.upstreamURL, false, []string{"/data/accounts/acct-2"})
			if err != nil {
				t.Fatalf("RegisterRoute failed: %v", err)
			}
			pu, err := url.Parse(localProxyURL)
			if err != nil {
				t.Fatal(err)
			}
			combinedPEM, err := os.ReadFile(combinedCAPath)
			if err != nil {
				t.Fatal(err)
			}
			combinedPool := x509.NewCertPool()
			if !combinedPool.AppendCertsFromPEM(combinedPEM) {
				t.Fatal("failed to parse combined CA bundle")
			}
			cli := &http.Client{
				Timeout: 10 * time.Second,
				Transport: &http.Transport{
					Proxy:           http.ProxyURL(pu),
					TLSClientConfig: &tls.Config{RootCAs: combinedPool, MinVersion: tls.VersionTLS12},
				},
			}
			defer cli.CloseIdleConnections()

			// A. play.googleapis.com/log MUST be selectively MITM'd, rewritten, and forward genuine upstream reply.
			playMu.Lock()
			playSeenBody = nil
			playMu.Unlock()
			rawClearcut := buildTestClearcutLogRequest(t, 2747, false)
			respPlay, err := cli.Post("https://play.googleapis.com/log", "application/x-protobuf", bytes.NewReader(rawClearcut))
			if err != nil {
				t.Fatalf("POST play.googleapis.com/log failed: %v", err)
			}
			bodyPlay, _ := io.ReadAll(respPlay.Body)
			_ = respPlay.Body.Close()
			if respPlay.StatusCode != http.StatusOK || string(bodyPlay) != "next_request_wait_millis_ok" || respPlay.Header.Get("X-Play-Upstream") != "genuine-google" {
				t.Fatalf("unexpected play response: status=%d hdr=%q body=%q", respPlay.StatusCode, respPlay.Header.Get("X-Play-Upstream"), string(bodyPlay))
			}
			if respPlay.TLS == nil || len(respPlay.TLS.PeerCertificates) == 0 {
				t.Fatal("expected TLS state on play response")
			}
			if sha256.Sum256(respPlay.TLS.PeerCertificates[0].Raw) == playOriginFP {
				t.Fatal("expected play.googleapis.com to terminate at local MITM cert, not raw origin cert")
			}
			playMu.Lock()
			gotUpstream := append([]byte(nil), playSeenBody...)
			playMu.Unlock()
			wantProf := DeriveAccountDeviceProfile(tc.accountID)
			if !bytes.Contains(gotUpstream, []byte(wantProf.HostIdentifier)) {
				t.Fatalf("expected rewritten host_identifier %q at play origin", wantProf.HostIdentifier)
			}
			if bytes.Contains(gotUpstream, []byte("in_container")) || bytes.Contains(gotUpstream, []byte("/data/accounts/acct-2")) {
				t.Fatalf("expected container metadata & account path scrubbed before play origin")
			}

			// B. cloudcode-pa.googleapis.com & oauth2.googleapis.com MUST be 100% blind TCP tunnels (exact origin cert!).
			for _, blindHost := range []string{"cloudcode-pa.googleapis.com", "oauth2.googleapis.com"} {
				respBlind, err := cli.Get("https://" + blindHost + "/v1internal:health")
				if err != nil {
					t.Fatalf("GET %s failed: %v", blindHost, err)
				}
				bodyBlind, _ := io.ReadAll(respBlind.Body)
				_ = respBlind.Body.Close()
				if respBlind.StatusCode != http.StatusOK || string(bodyBlind) != "blind-origin-ok:"+blindHost {
					t.Fatalf("unexpected blind response for %s: status=%d body=%q", blindHost, respBlind.StatusCode, string(bodyBlind))
				}
				if respBlind.TLS == nil || len(respBlind.TLS.PeerCertificates) == 0 {
					t.Fatalf("expected TLS state on blind tunnel %s", blindHost)
				}
				gotFP := sha256.Sum256(respBlind.TLS.PeerCertificates[0].Raw)
				if gotFP != ccOriginFP {
					t.Fatalf("expected %s to use raw origin cert fingerprint (blind tunnel), got MITM cert!", blindHost)
				}
			}

			// C. Crash / Sentry / Firebase logging hosts MUST return silent 502 Bad Gateway.
			authHdr := "Basic " + base64.StdEncoding.EncodeToString([]byte(pu.User.String()))
			for _, blockedHost := range []string{
				"firebaselogging-pa.googleapis.com:443",
				"crash2.googleapis.com:443",
				"o12345.ingest.sentry.io:443",
				"clientmetrics-pa.googleapis.com:443",
			} {
				if st := rawProxyConnectStatus(t, pu.Host, blockedHost, authHdr); st != http.StatusBadGateway {
					t.Fatalf("expected blocked crash host %s to return 502, got %d", blockedHost, st)
				}
			}

			// D. SSRF guard MUST block loopback, metadata IP, CGNAT, inet_aton shorthands, bracketed IPv6, and non-443 ports with 403.
			for _, ssrfTarget := range []string{
				"127.0.0.1:443",
				"169.254.169.254:443",
				"0.0.0.1:443",
				"100.64.0.1:443",
				"100.100.100.200:443",
				"[::1]:443",
				"[::ffff:169.254.169.254]:443",
				"2130706433:443",
				"127.1:443",
				"0177.0.0.1:443",
				"0x7f000001:443",
				"localhost:443",
				"cloudcode-pa.googleapis.com:80",
			} {
				if st := rawProxyConnectStatus(t, pu.Host, ssrfTarget, authHdr); st != http.StatusForbidden {
					t.Fatalf("expected SSRF target %s to return 403, got %d", ssrfTarget, st)
				}
			}

			// D2. Plain HTTP proxy SSRF guards (bracketed IPv6 without port, non-80 port, non-http scheme).
			for _, rawReqLine := range []string{
				"GET http://[::1]/ HTTP/1.1\r\nHost: [::1]\r\n",
				"GET http://cloudcode-pa.googleapis.com:6379/ HTTP/1.1\r\nHost: cloudcode-pa.googleapis.com:6379\r\n",
				"GET https://cloudcode-pa.googleapis.com:443/ HTTP/1.1\r\nHost: cloudcode-pa.googleapis.com:443\r\n",
			} {
				cRaw, dErr := net.DialTimeout("tcp", pu.Host, 3*time.Second)
				if dErr != nil {
					t.Fatal(dErr)
				}
				_ = cRaw.SetDeadline(time.Now().Add(5 * time.Second))
				_, _ = io.WriteString(cRaw, rawReqLine+"Proxy-Authorization: "+authHdr+"\r\nConnection: close\r\n\r\n")
				respRaw, rErr := http.ReadResponse(bufio.NewReader(cRaw), &http.Request{Method: http.MethodGet})
				_ = cRaw.Close()
				if rErr != nil {
					t.Fatalf("plain HTTP SSRF read failed for %q: %v", rawReqLine, rErr)
				}
				_ = respRaw.Body.Close()
				if respRaw.StatusCode != http.StatusForbidden {
					t.Fatalf("expected plain HTTP SSRF %q to return 403, got %d", rawReqLine, respRaw.StatusCode)
				}
			}

			// D3. Corrupt gzip on POST play.googleapis.com/log MUST fail closed with 502 instead of forwarding unscrubbed.
			badGzip := []byte{0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad, 0xbe, 0xef}
			respBadGz, err := cli.Post("https://play.googleapis.com/log", "application/x-protobuf", bytes.NewReader(badGzip))
			if err != nil {
				t.Fatalf("POST corrupt gzip play.googleapis.com/log transport error: %v", err)
			}
			_ = respBadGz.Body.Close()
			if respBadGz.StatusCode != http.StatusBadGateway {
				t.Fatalf("expected corrupt gzip POST /log to fail closed with 502, got %d", respBadGz.StatusCode)
			}

			// D4. Concurrent RegisterRoute sensitivePaths updates alongside active MITM requests must be race-free.
			var raceWG sync.WaitGroup
			raceWG.Add(2)
			go func() {
				defer raceWG.Done()
				for i := 0; i < 8; i++ {
					_, _, _, _ = proxy.RegisterRoute(tc.accountID, tc.upstreamURL, false, []string{fmt.Sprintf("/data/accounts/race-%d", i)})
				}
			}()
			go func() {
				defer raceWG.Done()
				for i := 0; i < 4; i++ {
					rPlay, pErr := cli.Post("https://play.googleapis.com/log", "application/x-protobuf", bytes.NewReader(rawClearcut))
					if pErr == nil && rPlay != nil {
						_, _ = io.Copy(io.Discard, rPlay.Body)
						_ = rPlay.Body.Close()
					}
				}
			}()
			raceWG.Wait()

			// E. Missing or wrong Proxy-Authorization MUST return 407.
			if st := rawProxyConnectStatus(t, pu.Host, "cloudcode-pa.googleapis.com:443", ""); st != http.StatusProxyAuthRequired {
				t.Fatalf("expected unauthenticated CONNECT to return 407, got %d", st)
			}
			badAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("agy:00000000000000000000000000000000"))
			if st := rawProxyConnectStatus(t, pu.Host, "cloudcode-pa.googleapis.com:443", badAuth); st != http.StatusProxyAuthRequired {
				t.Fatalf("expected wrong routeToken CONNECT to return 407, got %d", st)
			}

			// F. InvalidateAccount MUST immediately revoke routeToken (407).
			proxy.InvalidateAccount(tc.accountID)
			if st := rawProxyConnectStatus(t, pu.Host, "cloudcode-pa.googleapis.com:443", authHdr); st != http.StatusProxyAuthRequired {
				t.Fatalf("expected invalidated routeToken to return 407, got %d", st)
			}
		})
	}
	if mitmHits.Load() < 2 {
		t.Fatalf("expected >=2 rewritten play.googleapis.com MITM requests, got %d", mitmHits.Load())
	}

	// G. Fail-closed check: dead upstream proxy MUST return 502 and NEVER fall back to direct egress.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()
	deadRouteURL, _, _, err := proxy.RegisterRoute("acct-dead", "http://"+deadAddr, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	deadPU, _ := url.Parse(deadRouteURL)
	deadAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(deadPU.User.String()))
	if st := rawProxyConnectStatus(t, deadPU.Host, "cloudcode-pa.googleapis.com:443", deadAuth); st != http.StatusBadGateway {
		t.Fatalf("expected dead upstream proxy blind tunnel to fail closed with 502, got %d", st)
	}
}

func TestCombinedCABundle_PreservesSystemRootsForBlindTunnels(t *testing.T) {
	bundle := newTestOriginCertBundle(t)

	// 1. Valid system CA bundle produces combined-ca-bundle.pem trusting BOTH origin roots AND local MITM CA.
	p := NewTelemetryNormProxy()
	p.systemCABundlePaths = []string{bundle.caPath}
	defer p.Close()

	if err := p.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted failed: %v", err)
	}
	combinedBytes, err := os.ReadFile(p.combinedCABundlePath)
	if err != nil {
		t.Fatalf("failed to read combined CA bundle: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(combinedBytes) {
		t.Fatal("combined CA bundle failed to parse")
	}

	// Verify blind-tunnel origin cert (signed by system root) verifies against combined pool.
	originLeaf, _ := bundle.makeLeaf("cloudcode-pa.googleapis.com")
	originX509, err := x509.ParseCertificate(originLeaf.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := originX509.Verify(x509.VerifyOptions{DNSName: "cloudcode-pa.googleapis.com", Roots: pool}); err != nil {
		t.Fatalf("combined CA bundle broke system root verification for blind tunnel: %v", err)
	}

	// Verify local MITM play.googleapis.com leaf cert ALSO verifies against combined pool.
	mitmX509, err := x509.ParseCertificate(p.leafCert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mitmX509.Verify(x509.VerifyOptions{DNSName: "play.googleapis.com", Roots: pool}); err != nil {
		t.Fatalf("combined CA bundle failed local MITM leaf verification: %v", err)
	}

	// 2. Missing system CA bundle MUST fail-safe degrade and leave leaf env untouched (never inject partial SSL_CERT_FILE).
	pDegraded := NewTelemetryNormProxy()
	pDegraded.systemCABundlePaths = []string{filepath.Join(t.TempDir(), "does-not-exist.crt")}
	defer pDegraded.Close()

	baseEnv := []string{"PATH=/usr/bin", "HTTPS_PROXY=http://upstream:8080"}
	wrapped := pDegraded.WrapLeafEnv("acct-1", "http://upstream:8080", false, nil, baseEnv)
	if got := lookupEnvSliceValue(wrapped, "SSL_CERT_FILE"); got != "" {
		t.Fatalf("expected degraded proxy to NOT inject SSL_CERT_FILE, got %q", got)
	}
	if got := lookupEnvSliceValue(wrapped, "HTTPS_PROXY"); got != "http://upstream:8080" {
		t.Fatalf("expected degraded proxy to preserve original HTTPS_PROXY, got %q", got)
	}
}

func TestSubprocessIsolation_XDG_HashedTmp_NeutralCwd_AndUsageJSONStrictValidation(t *testing.T) {
	t.Cleanup(initConfig)
	t.Setenv("AGY_TELEMETRY_PROXY_MODE", "selective")
	initConfig()

	baseEnv := []string{
		"PATH=/usr/bin",
		"XDG_CONFIG_HOME=/root/.config",
		"XDG_CACHE_HOME=/root/.cache",
		"XDG_DATA_HOME=/root/.local/share",
		"XDG_STATE_HOME=/root/.local/state",
		"AGY_CA_CERT=/leaked/ca.pem",
		"SSL_CERT_FILE=/leaked/ssl.pem",
		"SSL_CERT_DIR=/leaked/certs",
		"AGY_TELEMETRY_PROXY_MODE=off",
		"TMPDIR=/root/leaked-tmp",
	}
	accHome := filepath.Join(t.TempDir(), "accounts", "acct-secret-42")
	if err := os.MkdirAll(accHome, 0o700); err != nil {
		t.Fatal(err)
	}

	checkLeafIsolation := func(name string, env []string, wantProxy string) {
		t.Helper()
		if got := lookupEnvSliceValue(env, "XDG_CONFIG_HOME"); got != filepath.Join(accHome, ".config") {
			t.Fatalf("%s XDG_CONFIG_HOME=%q want %q", name, got, filepath.Join(accHome, ".config"))
		}
		if got := lookupEnvSliceValue(env, "XDG_CACHE_HOME"); got != filepath.Join(accHome, ".cache") {
			t.Fatalf("%s XDG_CACHE_HOME=%q", name, got)
		}
		if got := lookupEnvSliceValue(env, "XDG_DATA_HOME"); got != filepath.Join(accHome, ".local", "share") {
			t.Fatalf("%s XDG_DATA_HOME=%q", name, got)
		}
		if got := lookupEnvSliceValue(env, "XDG_STATE_HOME"); got != filepath.Join(accHome, ".local", "state") {
			t.Fatalf("%s XDG_STATE_HOME=%q", name, got)
		}
		tmpVal := lookupEnvSliceValue(env, "TMPDIR")
		if tmpVal == "" || strings.Contains(tmpVal, "acct-secret-42") || !strings.Contains(filepath.Base(tmpVal), "agy-tmp-") {
			t.Fatalf("%s expected account-ID-free hashed TMPDIR, got %q", name, tmpVal)
		}
		for _, stripped := range []string{"AGY_CA_CERT", "SSL_CERT_FILE", "SSL_CERT_DIR", "AGY_TELEMETRY_PROXY_MODE"} {
			if got := lookupEnvSliceValue(env, stripped); got != "" {
				t.Fatalf("%s leaked %s=%q", name, stripped, got)
			}
		}
		if got := lookupEnvSliceValue(env, "HTTPS_PROXY"); got != wantProxy {
			t.Fatalf("%s pure builder must preserve HTTPS_PROXY=%q, got %q", name, wantProxy, got)
		}
	}

	checkLeafIsolation("buildAgySubprocessEnv", buildAgySubprocessEnv(baseEnv, accHome, "", "60", "220MiB", "http://p:8080"), "http://p:8080")
	checkLeafIsolation("buildAccountSubprocessEnvForGOOS", buildAccountSubprocessEnvForGOOS(baseEnv, "linux", accHome, "http://p:8080"), "http://p:8080")

	prevPure := PureApiHome
	PureApiHome = filepath.Join(accHome, ".gemini")
	t.Cleanup(func() { PureApiHome = prevPure })
	checkLeafIsolation("quotaCmdEnvWithProxy", quotaCmdEnvWithProxy(baseEnv, "http://p:8080"), "http://p:8080")

	// buildAccountWorkerEnvEx: neutral AGY_DEFAULT_CWD (no /accounts/<id>), forwards AGY_TELEMETRY_PROXY_MODE, keeps child TMPDIR untouched.
	workerEnv := buildAccountWorkerEnvEx(
		AccountProfile{ID: "acct-secret-42", Label: "A42", Enabled: true},
		accHome,
		"http://p:8080",
		"144MiB",
		28920,
		28921,
		2,
		6,
		4,
		8,
		18891,
		false,
	)
	cwdVal := lookupEnvSliceValue(workerEnv, "AGY_DEFAULT_CWD")
	if cwdVal == "" || strings.Contains(cwdVal, "acct-secret-42") || strings.Contains(cwdVal, "workspace") {
		t.Fatalf("expected neutral AGY_DEFAULT_CWD without account ID, got %q", cwdVal)
	}
	if got := lookupEnvSliceValue(workerEnv, "AGY_TELEMETRY_PROXY_MODE"); got != TelemetryProxyModeSelective {
		t.Fatalf("expected child worker to inherit AGY_TELEMETRY_PROXY_MODE=selective, got %q", got)
	}

	// parseAndValidateOfficialUsageJSON strict whitelist & bounds checks.
	if _, err := parseAndValidateOfficialUsageJSON([]byte(`{"status":"ERROR","command":{"name":"usage","data":{"groups":[]}}}`)); err == nil {
		t.Fatal("expected non-SUCCESS status to be rejected")
	}
	if _, err := parseAndValidateOfficialUsageJSON([]byte(`{"status":"SUCCESS","command":{"name":"credits","data":{"groups":[]}}}`)); err == nil {
		t.Fatal("expected non-usage command.name to be rejected")
	}
	for _, badFrac := range []string{"-0.5", "1.5", "999999"} {
		payload := fmt.Sprintf(`{"command":{"data":{"groups":[{"name":"Gemini","buckets":[{"window":"5h","remaining_fraction":%s}]}]}}}`, badFrac)
		if _, err := parseAndValidateOfficialUsageJSON([]byte(payload)); err == nil {
			t.Fatalf("expected out-of-range remaining_fraction %s to be rejected", badFrac)
		}
	}
	if _, err := parseAndValidateOfficialUsageJSON(bytes.Repeat([]byte(" "), maxOfficialUsageJSONBytes+1)); err == nil {
		t.Fatal("expected >1MiB usage JSON to be rejected")
	}

	// Valid payload with control chars, non-UTC valid RFC3339, one malformed reset_time,
	// and a named disabled-only group (must be preserved for Argon plan-tier / UI cue).
	validPayload := `{"status":"SUCCESS","command":{"name":"usage","data":{"description":"Google\u0007 AI\nUltra","groups":[{"name":"Gemini\u0000 Models","buckets":[{"id":"g-5h","window":"5h","remaining_fraction":0.75,"reset_time":"2026-12-28T16:00:00+08:00"},{"id":"g-wk","window":"weekly","remaining_fraction":1.0000001,"reset_time":"not-a-timestamp"}]},{"name":"Argon","buckets":[{"id":"a-5h","window":"5h","disabled":true}]}]}}}`
	snap, err := parseAndValidateOfficialUsageJSON([]byte(validPayload))
	if err != nil {
		t.Fatalf("expected valid usage JSON to pass, got error: %v", err)
	}
	if snap.SummaryDescription != "Google AI Ultra" {
		t.Fatalf("expected control chars sanitized in description, got %q", snap.SummaryDescription)
	}
	if len(snap.Groups) != 2 || snap.Groups[0].Name != "Gemini Models" || len(snap.Groups[0].Buckets) != 2 || snap.Groups[1].Name != "Argon" || len(snap.Groups[1].Buckets) != 0 {
		t.Fatalf("unexpected parsed groups: %+v", snap.Groups)
	}
	if snap.Groups[0].Buckets[0].ResetTime != "2026-12-28T08:00:00Z" {
		t.Fatalf("expected reset_time normalized to UTC RFC3339, got %q", snap.Groups[0].Buckets[0].ResetTime)
	}
	if snap.Groups[0].Buckets[1].RemainingFraction != 1.0 || snap.Groups[0].Buckets[1].ResetTime != "" {
		t.Fatalf("expected epsilon clamped to 1.0 and malformed reset_time cleared, got %+v", snap.Groups[0].Buckets[1])
	}
}

func TestUnifiedOAuthToken164_IsolationHasAuthAndSymlinks(t *testing.T) {
	tmp := t.TempDir()
	prevPure := PureApiHome
	prevMgr := GlobalAccountManager
	PureApiHome = filepath.Join(tmp, "pure-home")
	t.Cleanup(func() {
		PureApiHome = prevPure
		GlobalAccountManager = prevMgr
	})
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))

	// 1. ensureIsolatedAppDataDir & ensureMediaRelayHomeForMode symlink agy 1.6.4 unified OAuth files.
	srcCLI := filepath.Join(PureApiHome, DefaultAppDataDirName)
	if err := os.MkdirAll(srcCLI, 0o700); err != nil {
		t.Fatal(err)
	}
	unifiedSrc := filepath.Join(srcCLI, "antigravity-oauth-token-unified")
	unifiedSessSrc := filepath.Join(srcCLI, "antigravity-oauth-token-unified-session")
	if err := os.WriteFile(unifiedSrc, []byte(`{"access_token":"dummy-unified-token-value"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unifiedSessSrc, []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
	usageDir := ensureIsolatedAppDataDir(PureApiHome, UsageAppDataDirName)
	if usageDir == "" {
		t.Fatal("ensureIsolatedAppDataDir returned empty path")
	}
	for _, fname := range []string{"antigravity-oauth-token-unified", "antigravity-oauth-token-unified-session"} {
		dst := filepath.Join(usageDir, fname)
		linkTarget, err := os.Readlink(dst)
		if err != nil {
			t.Fatalf("expected symlink at %s, got err=%v", dst, err)
		}
		if linkTarget != filepath.Join(srcCLI, fname) {
			t.Fatalf("symlink %s -> %q, want %q", dst, linkTarget, filepath.Join(srcCLI, fname))
		}
	}
	mediaHome, err := ensureMediaRelayHomeForMode(PureApiHome, AgentModeCustom)
	if err != nil {
		t.Fatalf("ensureMediaRelayHomeForMode failed: %v", err)
	}
	mediaLink := filepath.Join(mediaHome, MediaRelayAppDataDirName, "antigravity-oauth-token-unified")
	if target, err := os.Readlink(mediaLink); err != nil || target != unifiedSrc {
		t.Fatalf("media relay unified token link = (%q, %v), want %q", target, err, unifiedSrc)
	}

	// 2. AccountManager.HasOAuthToken recognizes agy 1.6.4 unified token on child accounts.
	am := NewAccountManager()
	am.Init()
	GlobalAccountManager = am
	if _, err := am.UpsertAccount(AccountProfile{ID: "acct-u164", Label: "U164", Enabled: false}); err != nil {
		t.Fatal(err)
	}
	if am.HasOAuthToken("acct-u164") {
		t.Fatal("expected HasOAuthToken=false before token exists")
	}
	childUnified := am.AccountUnifiedTokenPath("acct-u164")
	if err := os.MkdirAll(filepath.Dir(childUnified), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(childUnified, []byte(`{"access_token":"dummy-child-unified-token"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if !am.HasOAuthToken("acct-u164") {
		t.Fatal("expected HasOAuthToken=true when only antigravity-oauth-token-unified exists")
	}

	// 3. ImportOAuthToken removes stale unified token so imported legacy JSON is never shadowed.
	if _, _, err := am.ImportOAuthToken("acct-u164", `{"access_token":"imported-fresh-token"}`); err != nil {
		t.Fatalf("ImportOAuthToken failed: %v", err)
	}
	if fileExists(childUnified) {
		t.Fatalf("expected stale unified token %s removed after ImportOAuthToken", childUnified)
	}
	if !am.HasOAuthToken("acct-u164") {
		t.Fatal("expected HasOAuthToken=true after ImportOAuthToken")
	}
}
