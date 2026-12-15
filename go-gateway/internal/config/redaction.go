package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var (
	authSchemeLogRE        = regexp.MustCompile(`(?i)((?:Bearer|Basic)\s+)[A-Za-z0-9._~+/-]+=*`)
	mcpPathLogRE           = regexp.MustCompile(`/mcp/[^\s"'\\<>?#]+`)
	queryKeyLogRE          = regexp.MustCompile(`(?i)([?&](?:key|api_key|apikey|access_token|refresh_token|token|sig|signature|x-amz-signature|x-goog-signature)=)[^&\s"'\\<>#]+`)
	geminiMidPathKeyLogRE  = regexp.MustCompile(`(?i)^(/key=)[^/\s"'\\<>?#]+(:(?:generateContent|streamGenerateContent|countTokens))$`)
	geminiTailPathKeyLogRE = regexp.MustCompile(`(?i)(/key=)[^/\s"'\\<>?#]+`)
	secretFieldLogRE       = regexp.MustCompile(`(?i)("(?:tenant|tenantkey|authorization|x-api-key|x-goog-api-key|api_key|apikey|access_token|refresh_token)"\s*:\s*)"[^"\r\n]*"`)
	anyURLQueryValRE       = regexp.MustCompile(`([?&][^=&#\s"'\\<>]+)=[^&#\s"'\\<>]+`)
	urlUserInfoLogRE       = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s"'\\<>@]+@`)
	clientKeyLogRE         = regexp.MustCompile(`agy-(?:ck|child|probe)-[A-Za-z0-9_-]{8,}`)
	googleOAuthTokenRE     = regexp.MustCompile(`ya29\.[A-Za-z0-9._~+/-]{10,}`)
)

func hasAuthSchemeHint(s string) bool {
	if len(s) < 6 {
		return false
	}
	if strings.IndexByte(s, 'b') < 0 && strings.IndexByte(s, 'B') < 0 {
		return false
	}
	return strings.ContainsAny(s, " \t\n\r\v\f")
}

// RedactSecretsInString masks bearer tokens, MCP paths, API keys, and credential query parameters in log strings.
func RedactSecretsInString(s string) string {
	if s == "" {
		return s
	}
	if strings.Contains(s, "agy-ck-") || strings.Contains(s, "agy-child-") || strings.Contains(s, "agy-probe-") {
		s = clientKeyLogRE.ReplaceAllString(s, "agy-ck-[REDACTED]")
	}
	if strings.Contains(s, "ya29.") {
		s = googleOAuthTokenRE.ReplaceAllString(s, "[REDACTED]")
	}
	if hasAuthSchemeHint(s) {
		s = authSchemeLogRE.ReplaceAllString(s, `${1}[REDACTED]`)
	}
	if strings.Contains(s, "://") && strings.IndexByte(s, '@') >= 0 {
		s = urlUserInfoLogRE.ReplaceAllString(s, `${1}[REDACTED]@`)
	}
	if strings.Contains(s, "/mcp/") {
		s = mcpPathLogRE.ReplaceAllString(s, `/mcp/[REDACTED]`)
	}
	if strings.IndexByte(s, '=') >= 0 && (strings.IndexByte(s, '?') >= 0 || strings.IndexByte(s, '&') >= 0) {
		s = queryKeyLogRE.ReplaceAllString(s, `${1}[REDACTED]`)
	}
	if strings.IndexByte(s, '/') >= 0 && strings.IndexByte(s, '=') >= 0 {
		s = geminiTailPathKeyLogRE.ReplaceAllStringFunc(s, func(m string) string {
			if geminiMidPathKeyLogRE.MatchString(m) {
				return geminiMidPathKeyLogRE.ReplaceAllString(m, `${1}[REDACTED]${2}`)
			}
			return m[:5] + "[REDACTED]"
		})
	}
	if strings.IndexByte(s, '"') >= 0 && strings.IndexByte(s, ':') >= 0 {
		s = secretFieldLogRE.ReplaceAllString(s, `${1}"[REDACTED]"`)
	}
	return s
}

// RedactURLSecretsForError scrubs all query parameter values in addition to known secret patterns.
func RedactURLSecretsForError(s string) string {
	s = RedactSecretsInString(s)
	if strings.IndexByte(s, '=') >= 0 && (strings.IndexByte(s, '?') >= 0 || strings.IndexByte(s, '&') >= 0) {
		return anyURLQueryValRE.ReplaceAllString(s, `${1}=[REDACTED]`)
	}
	return s
}

// RedactLogValue redacts secret fields and string values recursively before log encoding
// using copy-on-write on typed maps and slices.
func RedactLogValue(v any) any {
	out, _ := redactLogValueCoW(v)
	return out
}

func redactLogValueCoW(v any) (any, bool) {
	switch x := v.(type) {
	case string:
		nv := RedactSecretsInString(x)
		if nv == x {
			return v, false
		}
		return nv, true
	case map[string]any:
		if x == nil {
			return v, false
		}
		header, _ := x["name"].(string)
		headerIsSecret := header != "" && isSecretLogKeyFold(header)
		var out map[string]any
		for k, val := range x {
			var nv any
			var ch bool
			if isSecretLogKeyFold(k) || (headerIsSecret && strings.EqualFold(k, "value")) {
				nv = "[REDACTED]"
				s, ok := val.(string)
				ch = !ok || s != "[REDACTED]"
			} else {
				nv, ch = redactLogValueCoW(val)
			}
			if out == nil {
				if !ch {
					continue
				}
				out = make(map[string]any, len(x))
				for k0, v0 := range x {
					out[k0] = v0
				}
			}
			out[k] = nv
		}
		if out == nil {
			return v, false
		}
		return out, true
	case map[string]string:
		if x == nil {
			return v, false
		}
		header := x["name"]
		headerIsSecret := header != "" && isSecretLogKeyFold(header)
		var out map[string]string
		for k, val := range x {
			var nv string
			if isSecretLogKeyFold(k) || (headerIsSecret && strings.EqualFold(k, "value")) {
				nv = "[REDACTED]"
			} else {
				nv = RedactSecretsInString(val)
			}
			if out == nil {
				if nv == val {
					continue
				}
				out = make(map[string]string, len(x))
				for k0, v0 := range x {
					out[k0] = v0
				}
			}
			out[k] = nv
		}
		if out == nil {
			return v, false
		}
		return out, true
	case []any:
		var out []any
		for i, val := range x {
			nv, ch := redactLogValueCoW(val)
			if out == nil && ch {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	case []string:
		var out []string
		for i, val := range x {
			nv := RedactSecretsInString(val)
			if out == nil && nv != val {
				out = make([]string, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	case []map[string]any:
		var out []map[string]any
		for i, val := range x {
			nv, ch := redactLogValueCoW(val)
			if out == nil && ch {
				out = make([]map[string]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv.(map[string]any)
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

func redactLogValueForJSON(v any) (any, bool, error) {
	switch x := v.(type) {
	case nil, bool,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, uintptr,
		float32, float64,
		json.Number, time.Time, time.Duration,
		[]int, []int64, []float64, []bool:
		return v, false, nil
	case string:
		nv := RedactSecretsInString(x)
		if nv == x {
			return v, false, nil
		}
		return nv, true, nil
	case map[string]any:
		if x == nil {
			return v, false, nil
		}
		header, _ := x["name"].(string)
		headerIsSecret := header != "" && isSecretLogKeyFold(header)
		var out map[string]any
		for k, val := range x {
			var nv any
			var ch bool
			if isSecretLogKeyFold(k) || (headerIsSecret && strings.EqualFold(k, "value")) {
				nv = "[REDACTED]"
				s, ok := val.(string)
				ch = !ok || s != "[REDACTED]"
			} else {
				var err error
				nv, ch, err = redactLogValueForJSON(val)
				if err != nil {
					return nil, false, err
				}
			}
			if out == nil {
				if !ch {
					continue
				}
				out = make(map[string]any, len(x))
				for k0, v0 := range x {
					out[k0] = v0
				}
			}
			out[k] = nv
		}
		if out == nil {
			return v, false, nil
		}
		return out, true, nil
	case map[string]string:
		nv, ch := redactLogValueCoW(v)
		return nv, ch, nil
	case []any:
		if x == nil {
			return v, false, nil
		}
		var out []any
		for i, val := range x {
			nv, ch, err := redactLogValueForJSON(val)
			if err != nil {
				return nil, false, err
			}
			if out == nil && ch {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false, nil
		}
		return out, true, nil
	case []string:
		nv, ch := redactLogValueCoW(v)
		return nv, ch, nil
	case []map[string]any:
		if x == nil {
			return v, false, nil
		}
		var out []map[string]any
		for i, val := range x {
			nv, ch, err := redactLogValueForJSON(val)
			if err != nil {
				return nil, false, err
			}
			if out == nil && ch {
				out = make([]map[string]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv.(map[string]any)
			}
		}
		if out == nil {
			return v, false, nil
		}
		return out, true, nil
	default:
		// Complex / custom JSON types (structs, pointers, json.RawMessage, json.Marshaler):
		// normalize only this leaf via JSON round-trip while preserving exact numbers.
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, false, err
		}
		var parsed any
		if err = UnmarshalJSONPreserveNumbers(raw, &parsed); err != nil {
			return nil, false, err
		}
		redacted, _ := redactLogValueCoW(parsed)
		return redacted, true, nil
	}
}

func isSecretLogKeyFold(k string) bool {
	switch len(k) {
	case 6:
		return strings.EqualFold(k, "tenant") || strings.EqualFold(k, "apikey")
	case 7:
		return strings.EqualFold(k, "api_key")
	case 9:
		return strings.EqualFold(k, "tenantkey") || strings.EqualFold(k, "x-api-key")
	case 12:
		return strings.EqualFold(k, "access_token")
	case 13:
		return strings.EqualFold(k, "authorization") || strings.EqualFold(k, "refresh_token")
	case 14:
		return strings.EqualFold(k, "x-goog-api-key")
	default:
		return false
	}
}

func isSecretLogKey(k string) bool {
	return isSecretLogKeyFold(k)
}

// UnmarshalJSONPreserveNumbers decodes single-value JSON while preserving integers/decimals as json.Number.
func UnmarshalJSONPreserveNumbers(data []byte, dst any) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return errors.New("unexpected end of JSON input")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("invalid trailing characters after JSON value")
	}
	return nil
}

// RedactLogJSON marshals v in a single pass for typed maps/slices/scalars while preserving
// exact JSON numbers and masking credential fields.
func RedactLogJSON(v any) ([]byte, error) {
	redacted, _, err := redactLogValueForJSON(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(redacted)
}

// OpenPrivateLog opens or creates a private log file with 0600 permissions inside a 0700 parent dir.
func OpenPrivateLog(path, projectHome string) (*os.File, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	// Never change permissions on shared parent directories such as /tmp.
	if dir != os.TempDir() && dir != "/" && dir != "." && (projectHome == "" || dir != projectHome) {
		if err := os.Chmod(dir, 0700); err != nil {
			return nil, err
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	if err = f.Chmod(0600); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
