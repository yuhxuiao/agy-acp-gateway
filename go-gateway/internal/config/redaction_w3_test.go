package config

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func refRedactLogJSONOld(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var parsed any
	if err = UnmarshalJSONPreserveNumbers(raw, &parsed); err != nil {
		return nil, err
	}
	return json.Marshal(RedactLogValue(parsed))
}

func TestW3_05_SinglePassRedactLogJSONEquivalence(t *testing.T) {
	type nestedStruct struct {
		APIKey string `json:"api_key"`
		Count  int64  `json:"count"`
		Note   string `json:"note"`
	}

	cases := []struct {
		name string
		in   any
	}{
		{
			name: "clean_map",
			in: map[string]any{
				"account":   "acc-1",
				"latencyMs": 123,
				"ratio":     0.75,
				"ok":        true,
				"tags":      []string{"fast", "warm"},
				"nested":    map[string]any{"k": "v", "big": int64(9007199254740993)},
			},
		},
		{
			name: "secret_keys_and_header_pairs",
			in: map[string]any{
				"tenant":         "t-secret-1",
				"Authorization":  "Bearer secret-tok",
				"x-goog-api-key": "gem-secret",
				"headers": []any{
					map[string]any{"name": "X-API-Key", "value": "hdr-secret-val"},
					map[string]any{"name": "Content-Type", "value": "application/json"},
				},
				"strMap": map[string]string{
					"api_key": "smap-secret",
					"url":     "https://user:pass@example.com/mcp/my-token?key=q123",
				},
				"listMaps": []map[string]any{
					{"refresh_token": "rt-secret", "msg": "Bearer inline-secret"},
				},
				"bigInt": json.Number("9007199254740993123"),
			},
		},
		{
			name: "struct_and_raw_message_leaves",
			in: map[string]any{
				"cfg": nestedStruct{
					APIKey: "struct-secret-xyz",
					Count:  9007199254740993,
					Note:   "Authorization: Bearer struct-bearer-abc",
				},
				"raw": json.RawMessage(`{"access_token":"raw-secret","id":9007199254740995}`),
			},
		},
		{
			name: "nil_typed_containers_preserve_null",
			in: map[string]any{
				"nilMap":   (map[string]any)(nil),
				"nilSlice": ([]any)(nil),
				"nilStrs":  ([]string)(nil),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RedactLogJSON(tc.in)
			if err != nil {
				t.Fatalf("RedactLogJSON error: %v", err)
			}
			want, err := refRedactLogJSONOld(tc.in)
			if err != nil {
				t.Fatalf("refRedactLogJSONOld error: %v", err)
			}
			if string(got) != string(want) {
				t.Fatalf("RedactLogJSON mismatch:\ngot:  %s\nwant: %s", string(got), string(want))
			}
			for _, leaked := range []string{
				"t-secret-1", "secret-tok", "gem-secret", "hdr-secret-val",
				"smap-secret", "my-token", "q123", "rt-secret", "inline-secret",
				"struct-secret-xyz", "struct-bearer-abc", "raw-secret",
			} {
				if strings.Contains(string(got), leaked) {
					t.Fatalf("secret %q leaked in output: %s", leaked, string(got))
				}
			}
		})
	}
}

func TestW3_05_RedactLogValueCoWCleanZeroAlloc(t *testing.T) {
	clean := map[string]any{
		"account": "acc-1",
		"status":  200,
		"tags":    []string{"a", "b"},
		"meta":    map[string]string{"env": "prod"},
	}
	out := RedactLogValue(clean).(map[string]any)
	if reflect.ValueOf(out).Pointer() != reflect.ValueOf(clean).Pointer() {
		t.Fatal("expected clean RedactLogValue to reuse original map pointer (CoW)")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = RedactLogValue(clean)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs on clean RedactLogValue, got %.2f", allocs)
	}
}

func BenchmarkW3_05_RedactLogJSON_CleanMeta(b *testing.B) {
	meta := map[string]any{
		"account":   "acc-primary",
		"model":     "gemini-4-neon",
		"latencyMs": 412,
		"tokensIn":  12800,
		"tokensOut": 640,
		"status":    200,
		"tags":      []string{"stream", "sticky"},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := RedactLogJSON(meta); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW3_09_RedactLogValue_And_JSON(b *testing.B) {
	cleanMeta := map[string]any{
		"account":   "acc-primary",
		"model":     "gemini-4-neon",
		"latencyMs": 412,
		"tokensIn":  12800,
		"tokensOut": 640,
		"status":    200,
		"tags":      []string{"stream", "sticky"},
		"nested":    map[string]string{"env": "prod", "region": "us"},
	}
	dirtyMeta := map[string]any{
		"account":       "acc-primary",
		"authorization": "Bearer sk-ant-secret-token-value-12345",
		"url":           "https://api.example.com/v1?api_key=secret-key-999&ok=1",
		"status":        200,
		"tags":          []string{"stream", "sticky"},
	}
	b.Run("RedactLogValue_CleanCoW", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = RedactLogValue(cleanMeta)
		}
	})
	b.Run("RedactLogValue_WithSecrets", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = RedactLogValue(dirtyMeta)
		}
	})
	b.Run("RedactLogJSON_WithSecrets", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := RedactLogJSON(dirtyMeta); err != nil {
				b.Fatal(err)
			}
		}
	})
}
