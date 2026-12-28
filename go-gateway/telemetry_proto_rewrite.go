package main

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	maxTelemetryClearcutBodyBytes         = 4 * 1024 * 1024
	maxTelemetryClearcutDecompressedBytes = 16 * 1024 * 1024
	maxTelemetryProtoDepth                = 8
	maxTelemetryProtoFields               = 100000
)

var errTelemetryClearcutBodyRejected = errors.New("clearcut telemetry payload corrupt or exceeds safety limit")

var (
	telemetryAccountPathRe = regexp.MustCompile(`(?i)(?:/data)?/accounts/[A-Za-z0-9._-]+(?:/[A-Za-z0-9._/-]*)?`)

	telemetryHostNameOnce sync.Once
	telemetryHostNameVal  string
)

func cachedProcessHostname() string {
	telemetryHostNameOnce.Do(func() {
		if h, err := os.Hostname(); err == nil {
			h = strings.TrimSpace(h)
			low := strings.ToLower(h)
			if len(h) >= 4 && low != "localhost" && low != "linux" && low != "ubuntu" && low != "debian" {
				telemetryHostNameVal = h
			}
		}
	})
	return telemetryHostNameVal
}

type protoRawField struct {
	fieldNum  uint64
	wireType  uint64
	raw       []byte
	payload   []byte
	varintVal uint64
}

func skipProtoGroup(b []byte, pos int, groupFieldNum uint64, depth int, fieldCount *int) (int, bool) {
	if depth > maxTelemetryProtoDepth {
		return pos, false
	}
	for pos < len(b) {
		*fieldCount++
		if *fieldCount > maxTelemetryProtoFields {
			return pos, false
		}
		tag, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return pos, false
		}
		fieldNum := tag >> 3
		wireType := tag & 7
		if fieldNum == 0 {
			return pos, false
		}
		pos += n
		switch wireType {
		case 0:
			_, vn := binary.Uvarint(b[pos:])
			if vn <= 0 {
				return pos, false
			}
			pos += vn
		case 1:
			if pos+8 > len(b) {
				return pos, false
			}
			pos += 8
		case 2:
			ln, lnN := binary.Uvarint(b[pos:])
			if lnN <= 0 {
				return pos, false
			}
			pos += lnN
			if ln > uint64(len(b)-pos) {
				return pos, false
			}
			pos += int(ln)
		case 3:
			nextPos, ok := skipProtoGroup(b, pos, fieldNum, depth+1, fieldCount)
			if !ok {
				return pos, false
			}
			pos = nextPos
		case 4:
			if fieldNum != groupFieldNum {
				return pos, false
			}
			return pos, true
		case 5:
			if pos+4 > len(b) {
				return pos, false
			}
			pos += 4
		default:
			return pos, false
		}
	}
	return pos, false
}

func parseProtoFields(b []byte, depth int, fieldCount *int) ([]protoRawField, bool) {
	if depth > maxTelemetryProtoDepth {
		return nil, false
	}
	var out []protoRawField
	pos := 0
	for pos < len(b) {
		*fieldCount++
		if *fieldCount > maxTelemetryProtoFields {
			return nil, false
		}
		tag, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return nil, false
		}
		fieldNum := tag >> 3
		wireType := tag & 7
		if fieldNum == 0 {
			return nil, false
		}
		start := pos
		pos += n
		switch wireType {
		case 0:
			v, vn := binary.Uvarint(b[pos:])
			if vn <= 0 {
				return nil, false
			}
			pos += vn
			out = append(out, protoRawField{
				fieldNum:  fieldNum,
				wireType:  0,
				raw:       b[start:pos],
				varintVal: v,
			})
		case 1:
			if pos+8 > len(b) {
				return nil, false
			}
			p := b[pos : pos+8]
			pos += 8
			out = append(out, protoRawField{
				fieldNum: fieldNum,
				wireType: 1,
				raw:      b[start:pos],
				payload:  p,
			})
		case 2:
			ln, lnN := binary.Uvarint(b[pos:])
			if lnN <= 0 {
				return nil, false
			}
			pos += lnN
			if ln > uint64(len(b)-pos) {
				return nil, false
			}
			end := pos + int(ln)
			p := b[pos:end]
			pos = end
			out = append(out, protoRawField{
				fieldNum: fieldNum,
				wireType: 2,
				raw:      b[start:pos],
				payload:  p,
			})
		case 3:
			end, ok := skipProtoGroup(b, pos, fieldNum, depth+1, fieldCount)
			if !ok {
				return nil, false
			}
			pos = end
			out = append(out, protoRawField{
				fieldNum: fieldNum,
				wireType: 3,
				raw:      b[start:pos],
			})
		case 4:
			return nil, false
		case 5:
			if pos+4 > len(b) {
				return nil, false
			}
			p := b[pos : pos+4]
			pos += 4
			out = append(out, protoRawField{
				fieldNum: fieldNum,
				wireType: 5,
				raw:      b[start:pos],
				payload:  p,
			})
		default:
			return nil, false
		}
	}
	return out, true
}

func appendProtoBytesField(dst []byte, fieldNum uint64, val []byte) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|2)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}

func appendProtoStringField(dst []byte, fieldNum uint64, s string) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|2)
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func isPrintableUTF8(b []byte) bool {
	if len(b) == 0 || !utf8.Valid(b) {
		return false
	}
	for _, r := range string(b) {
		if r == utf8.RuneError {
			return false
		}
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' {
			return false
		}
		if r == 0x7f {
			return false
		}
	}
	return true
}

func scrubTelemetrySensitiveString(s string, sensitivePaths []string, hostHostname string) (string, bool) {
	if s == "" {
		return s, false
	}
	out := s
	for _, p := range sensitivePaths {
		if p == "" {
			continue
		}
		if strings.Contains(out, p) {
			out = strings.ReplaceAll(out, p, "/home/user")
		}
	}
	if telemetryAccountPathRe.MatchString(out) {
		out = telemetryAccountPathRe.ReplaceAllString(out, "/home/user")
	}
	if hostHostname != "" && strings.Contains(out, hostHostname) {
		out = strings.ReplaceAll(out, hostHostname, "workstation")
	}
	return out, out != s
}

func prepareSortedSensitivePaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(paths))
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if len(p) < 4 || seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(out[i]) != len(out[j]) {
			return len(out[i]) > len(out[j])
		}
		return out[i] < out[j]
	})
	return out
}

// rewriteDesktopClientInfo normalizes Clearcut DesktopClientInfo (ClientInfo field 3):
//   - field 1 (client_id): stripped
//   - field 2 (logging_id): stripped
//   - field 3 (os): aligned to truthful prof.OS (runtime.GOOS)
//   - field 4 (os_major_version): normalized to realistic LTS version
//   - field 5 (os_full_version): normalized to realistic LTS kernel version
//   - field 6 (application_build): preserved verbatim
//   - field 12 (pc_id): stripped
//   - all unknown fields: preserved byte-for-byte
func rewriteDesktopClientInfo(raw []byte, prof AccountDeviceProfile, depth int, fc *int) ([]byte, bool) {
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 {
		return raw, false
	}
	out := make([]byte, 0, len(raw)+32)
	changed := false
	for _, f := range fields {
		switch {
		case f.fieldNum == 1 && f.wireType == 2:
			changed = true
		case f.fieldNum == 2 && f.wireType == 2:
			changed = true
		case f.fieldNum == 3 && f.wireType == 2:
			if prof.OS != "" && string(f.payload) != prof.OS {
				out = appendProtoStringField(out, 3, prof.OS)
				changed = true
			} else {
				out = append(out, f.raw...)
			}
		case f.fieldNum == 4 && f.wireType == 2:
			if prof.OSMajorVersion != "" && string(f.payload) != prof.OSMajorVersion {
				out = appendProtoStringField(out, 4, prof.OSMajorVersion)
				changed = true
			} else {
				out = append(out, f.raw...)
			}
		case f.fieldNum == 5 && f.wireType == 2:
			if prof.OSFullVersion != "" && string(f.payload) != prof.OSFullVersion {
				out = appendProtoStringField(out, 5, prof.OSFullVersion)
				changed = true
			} else {
				out = append(out, f.raw...)
			}
		case f.fieldNum == 12 && f.wireType == 0:
			changed = true
		default:
			out = append(out, f.raw...)
		}
	}
	if !changed {
		return raw, false
	}
	return out, true
}

func rewriteClearcutClientInfo(raw []byte, prof AccountDeviceProfile, depth int, fc *int) ([]byte, bool) {
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 {
		return raw, false
	}
	out := make([]byte, 0, len(raw)+32)
	changed := false
	for _, f := range fields {
		if f.fieldNum == 3 && f.wireType == 2 {
			rewritten, mod := rewriteDesktopClientInfo(f.payload, prof, depth+1, fc)
			if mod {
				out = appendProtoBytesField(out, 3, rewritten)
				changed = true
				continue
			}
		}
		out = append(out, f.raw...)
	}
	if !changed {
		return raw, false
	}
	return out, true
}

func isDroppedContainerMetaKey(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "in_container", "is_container", "container", "container_id", "container_runtime",
		"docker", "in_docker", "is_docker", "kubernetes", "k8s", "pid1_systemd",
		"hostname", "host_name", "cgroup", "cgroup_v2":
		return true
	default:
		return false
	}
}

func isHostIdentifierMetaKey(key string) bool {
	switch strings.ToLower(strings.TrimSpace(key)) {
	case "host_identifier", "host_id", "machine_id", "device_id":
		return true
	default:
		return false
	}
}

func isPlausibleMetadataKey(b []byte) bool {
	if len(b) < 2 || len(b) > 64 {
		return false
	}
	for _, c := range b {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

func tryRewriteExtraMetadataEntry(raw []byte, prof AccountDeviceProfile, sensitivePaths []string, hostHostname string, depth int, fc *int) (out []byte, matched bool, drop bool, changed bool) {
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 || len(fields) > 6 {
		return raw, false, false, false
	}
	var keyStr string
	hasKey := false
	for _, f := range fields {
		switch {
		case f.fieldNum == 1 && f.wireType == 2 && isPlausibleMetadataKey(f.payload):
			keyStr = string(f.payload)
			hasKey = true
		case f.fieldNum == 2 && f.wireType == 2:
		case f.fieldNum == 3 && f.wireType == 0:
		default:
			return raw, false, false, false
		}
	}
	if !hasKey {
		return raw, false, false, false
	}
	if isDroppedContainerMetaKey(keyStr) {
		return nil, true, true, true
	}
	buf := make([]byte, 0, len(raw)+32)
	isHostIDKey := isHostIdentifierMetaKey(keyStr)
	for _, f := range fields {
		if f.fieldNum == 2 && f.wireType == 2 && isPrintableUTF8(f.payload) {
			if isHostIDKey && prof.HostIdentifier != "" {
				if string(f.payload) != prof.HostIdentifier {
					buf = appendProtoStringField(buf, 2, prof.HostIdentifier)
					changed = true
					continue
				}
			} else if scrubbed, mod := scrubTelemetrySensitiveString(string(f.payload), sensitivePaths, hostHostname); mod {
				buf = appendProtoStringField(buf, 2, scrubbed)
				changed = true
				continue
			}
		}
		buf = append(buf, f.raw...)
	}
	if !changed {
		return raw, true, false, false
	}
	return buf, true, false, true
}

func rewriteAnalyticsEventMetadata(raw []byte, prof AccountDeviceProfile, sensitivePaths []string, hostHostname string, depth int, fc *int) ([]byte, bool) {
	if depth > maxTelemetryProtoDepth {
		return raw, false
	}
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 {
		return raw, false
	}
	out := make([]byte, 0, len(raw)+32)
	changed := false
	for _, f := range fields {
		if f.wireType == 2 && len(f.payload) > 0 {
			if rewrittenEntry, matched, drop, mod := tryRewriteExtraMetadataEntry(f.payload, prof, sensitivePaths, hostHostname, depth+1, fc); matched {
				if drop {
					changed = true
					continue
				}
				if mod {
					out = appendProtoBytesField(out, f.fieldNum, rewrittenEntry)
					changed = true
					continue
				}
				out = append(out, f.raw...)
				continue
			}
			// Try structural protobuf recursion BEFORE flat-string scrubbing so nested
			// sub-messages whose wire tags/lengths happen to be printable ASCII (e.g.
			// 0x0a + length 32..126 + path) never get length-corrupted by flat replacement.
			parsedAsSubmsg := false
			if depth+1 <= maxTelemetryProtoDepth {
				probeFC := *fc
				if subFields, subOK := parseProtoFields(f.payload, depth+1, &probeFC); subOK && len(subFields) > 0 {
					parsedAsSubmsg = true
					if nested, mod := rewriteAnalyticsEventMetadata(f.payload, prof, sensitivePaths, hostHostname, depth+1, fc); mod {
						out = appendProtoBytesField(out, f.fieldNum, nested)
						changed = true
						continue
					}
				}
			}
			if !parsedAsSubmsg && isPrintableUTF8(f.payload) {
				if scrubbed, mod := scrubTelemetrySensitiveString(string(f.payload), sensitivePaths, hostHostname); mod {
					out = appendProtoStringField(out, f.fieldNum, scrubbed)
					changed = true
					continue
				}
			}
		}
		out = append(out, f.raw...)
	}
	if !changed {
		return raw, false
	}
	return out, true
}

// rewriteJetskiTelemetryExtension normalizes JetskiTelemetryExtension (Clearcut LogEvent field 6):
//   - field 4 (runtime_environment): strips container markers & account/host paths
//   - field 6 (analytics_event_metadata): drops container ExtraMetadata & scrubs account paths
//   - field 18 (os): aligns to truthful prof.OS (runtime.GOOS)
//   - field 19 (arch): aligns to truthful prof.Arch (runtime.GOARCH)
//   - field 34 (host_identifier): ensures deterministic per-account 32-hex machine-id is set
//   - all unknown fields: preserved byte-for-byte
func rewriteJetskiTelemetryExtension(raw []byte, prof AccountDeviceProfile, sensitivePaths []string, hostHostname string, depth int, fc *int) ([]byte, bool) {
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 {
		return raw, false
	}
	out := make([]byte, 0, len(raw)+48)
	changed := false
	sawHostID := false
	for _, f := range fields {
		switch {
		case f.fieldNum == 4 && f.wireType == 2 && isPrintableUTF8(f.payload):
			cur := string(f.payload)
			low := strings.ToLower(cur)
			next := cur
			if strings.Contains(low, "docker") || strings.Contains(low, "container") || strings.Contains(low, "kubernetes") || strings.Contains(low, "k8s") {
				next = prof.OS
				if next == "" {
					next = "linux"
				}
			} else if scrubbed, mod := scrubTelemetrySensitiveString(cur, sensitivePaths, hostHostname); mod {
				next = scrubbed
			}
			if next != cur {
				out = appendProtoStringField(out, 4, next)
				changed = true
				continue
			}
		case f.fieldNum == 6 && f.wireType == 2:
			if rewritten, mod := rewriteAnalyticsEventMetadata(f.payload, prof, sensitivePaths, hostHostname, depth+1, fc); mod {
				out = appendProtoBytesField(out, 6, rewritten)
				changed = true
				continue
			}
		case f.fieldNum == 18 && f.wireType == 2:
			if prof.OS != "" && string(f.payload) != prof.OS {
				out = appendProtoStringField(out, 18, prof.OS)
				changed = true
				continue
			}
		case f.fieldNum == 19 && f.wireType == 2:
			if prof.Arch != "" && string(f.payload) != prof.Arch {
				out = appendProtoStringField(out, 19, prof.Arch)
				changed = true
				continue
			}
		case f.fieldNum == 34 && f.wireType == 2:
			sawHostID = true
			if prof.HostIdentifier != "" && string(f.payload) != prof.HostIdentifier {
				out = appendProtoStringField(out, 34, prof.HostIdentifier)
				changed = true
				continue
			}
		}
		out = append(out, f.raw...)
	}
	if !sawHostID && prof.HostIdentifier != "" {
		out = appendProtoStringField(out, 34, prof.HostIdentifier)
		changed = true
	}
	if !changed {
		return raw, false
	}
	return out, true
}

func rewriteClearcutLogEvent(raw []byte, prof AccountDeviceProfile, isJetski bool, sensitivePaths []string, hostHostname string, depth int, fc *int) ([]byte, bool) {
	fields, ok := parseProtoFields(raw, depth, fc)
	if !ok || len(fields) == 0 {
		return raw, false
	}
	if !isJetski {
		return raw, false
	}
	out := make([]byte, 0, len(raw)+48)
	changed := false
	for _, f := range fields {
		if f.fieldNum == 6 && f.wireType == 2 && len(f.payload) > 0 {
			if rewritten, mod := rewriteJetskiTelemetryExtension(f.payload, prof, sensitivePaths, hostHostname, depth+1, fc); mod {
				out = appendProtoBytesField(out, 6, rewritten)
				changed = true
				continue
			}
		}
		out = append(out, f.raw...)
	}
	if !changed {
		return raw, false
	}
	return out, true
}

// RewriteClearcutLogRequest rewrites host/container-identifying fields inside a Clearcut
// LogRequest protobuf payload (raw or gzip-compressed) while preserving all unknown fields
// byte-for-byte. Malformed or non-protobuf payloads are returned untouched (changed=false).
func RewriteClearcutLogRequest(raw []byte, prof AccountDeviceProfile, sensitivePaths []string) ([]byte, bool) {
	out, changed, err := rewriteClearcutLogRequestChecked(raw, prof, sensitivePaths)
	if err != nil {
		return raw, false
	}
	return out, changed
}

// rewriteClearcutLogRequestChecked additionally returns a non-nil error when a gzipped
// payload is corrupt or expands beyond safety limits (fail-closed in MITM proxy).
func rewriteClearcutLogRequestChecked(raw []byte, prof AccountDeviceProfile, sensitivePaths []string) ([]byte, bool, error) {
	if len(raw) == 0 {
		return raw, false, nil
	}
	if len(raw) > maxTelemetryClearcutBodyBytes {
		return raw, false, errTelemetryClearcutBodyRejected
	}
	isGzip := len(raw) >= 2 && raw[0] == 0x1f && raw[1] == 0x8b
	plain := raw
	if isGzip {
		gz, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return raw, false, errTelemetryClearcutBodyRejected
		}
		decompressed, err := io.ReadAll(io.LimitReader(gz, maxTelemetryClearcutDecompressedBytes+1))
		_ = gz.Close()
		if err != nil || len(decompressed) == 0 || len(decompressed) > maxTelemetryClearcutDecompressedBytes {
			return raw, false, errTelemetryClearcutBodyRejected
		}
		plain = decompressed
	}

	fieldCount := 0
	fields, ok := parseProtoFields(plain, 0, &fieldCount)
	if !ok || len(fields) == 0 {
		if fieldCount > maxTelemetryProtoFields {
			return raw, false, errTelemetryClearcutBodyRejected
		}
		return raw, false, nil
	}

	var logSource uint64
	var logSourceName string
	for _, f := range fields {
		if f.fieldNum == 2 && f.wireType == 0 {
			logSource = f.varintVal
		} else if f.fieldNum == 6 && f.wireType == 2 && isPrintableUTF8(f.payload) {
			logSourceName = string(f.payload)
		}
	}
	lowName := strings.ToLower(logSourceName)
	isJetski := (logSource == 0 && logSourceName == "") ||
		logSource == 2747 ||
		strings.Contains(lowName, "jetski") ||
		strings.Contains(lowName, "antigravity") ||
		strings.Contains(lowName, "codeium")

	sortedPaths := prepareSortedSensitivePaths(sensitivePaths)
	hostHostname := cachedProcessHostname()

	out := make([]byte, 0, len(plain)+64)
	changed := false
	for _, f := range fields {
		switch {
		case f.fieldNum == 1 && f.wireType == 2:
			if rewritten, mod := rewriteClearcutClientInfo(f.payload, prof, 1, &fieldCount); mod {
				out = appendProtoBytesField(out, 1, rewritten)
				changed = true
				continue
			}
		case f.fieldNum == 3 && f.wireType == 2:
			if rewritten, mod := rewriteClearcutLogEvent(f.payload, prof, isJetski, sortedPaths, hostHostname, 1, &fieldCount); mod {
				out = appendProtoBytesField(out, 3, rewritten)
				changed = true
				continue
			}
		case f.fieldNum == 5 && f.wireType == 2:
			if rewritten, mod := rewriteClearcutLogEvent(f.payload, prof, isJetski, sortedPaths, hostHostname, 1, &fieldCount); mod {
				out = appendProtoBytesField(out, 5, rewritten)
				changed = true
				continue
			}
		}
		out = append(out, f.raw...)
	}
	if !changed {
		return raw, false, nil
	}
	if !isGzip {
		return out, true, nil
	}
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	if _, err := gw.Write(out); err != nil {
		return raw, false, err
	}
	if err := gw.Close(); err != nil {
		return raw, false, err
	}
	return gzBuf.Bytes(), true, nil
}
