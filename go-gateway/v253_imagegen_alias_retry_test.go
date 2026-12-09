package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/protocol"
)

func TestV253_NanoBanana3DiscoveryAllowlistAndCooldownFamily(t *testing.T) {
	// 1. Verify protocol helpers recognize all Nano Banana 3 & Flash Image aliases (case-insensitive, optional models/ prefix).
	aliasCases := []struct {
		raw        string
		wantImg    bool
		wantServed string
	}{
		{"gemini-3.1-flash-image", true, protocol.ImageGenModelID},
		{"gemini-3.1-flash-image-preview", true, protocol.ImageGenModelID},
		{"models/gemini-3.1-flash-image", true, protocol.ImageGenModelID},
		{"GEMINI-3.1-FLASH-IMAGE-PREVIEW", true, protocol.ImageGenModelID},
		{"gemini-nano-banana-3", true, protocol.ImageGenNanoBanana3ModelID},
		{"gemini-nano-banana-3-preview", true, protocol.ImageGenNanoBanana3ModelID},
		{"models/gemini-nano-banana-3", true, protocol.ImageGenNanoBanana3ModelID},
		{"  MODELS/GEMINI-NANO-BANANA-3-PREVIEW  ", true, protocol.ImageGenNanoBanana3ModelID},
		{"nano-banana-3", true, protocol.ImageGenNanoBanana3ModelID},
		{"nano-banana-3-preview", true, protocol.ImageGenNanoBanana3ModelID},
		{"nano-banana", true, protocol.ImageGenNanoBanana3ModelID},
		{"models/nano-banana", true, protocol.ImageGenNanoBanana3ModelID},
		{"gemini-4-carbon", false, protocol.ImageGenModelID},
		{"", false, protocol.ImageGenModelID},
	}
	for _, tc := range aliasCases {
		if got := protocol.IsImageGenModelID(tc.raw); got != tc.wantImg {
			t.Errorf("IsImageGenModelID(%q) = %v, want %v", tc.raw, got, tc.wantImg)
		}
		if got := isImageGenCanonicalModel(tc.raw); got != tc.wantImg {
			t.Errorf("isImageGenCanonicalModel(%q) = %v, want %v", tc.raw, got, tc.wantImg)
		}
		if got := protocol.ResolveImageGenResponseModel(tc.raw); got != tc.wantServed {
			t.Errorf("ResolveImageGenResponseModel(%q) = %q, want %q", tc.raw, got, tc.wantServed)
		}
	}

	// 2. Verify accountCooldownFamily maps all Nano Banana 3 aliases to "image_gen".
	for _, alias := range []string{
		"gemini-nano-banana-3",
		"gemini-nano-banana-3-preview",
		"nano-banana-3",
		"nano-banana-3-preview",
		"nano-banana",
		"models/gemini-nano-banana-3",
		"GEMINI-NANO-BANANA-3",
		"gemini-3.1-flash-image",
		"gemini-3.1-flash-image-preview",
	} {
		if got := accountCooldownFamily(alias); got != "image_gen" {
			t.Errorf("accountCooldownFamily(%q) = %q, want image_gen", alias, got)
		}
	}

	// 3. Verify normalizeCanonicalModelList collapses all Nano Banana 3 aliases to canonical ACL key gemini-3.1-flash-image.
	norm := normalizeCanonicalModelList([]string{"gemini-nano-banana-3", "nano-banana-3", "nano-banana", "gemini-3.1-flash-image-preview"})
	if len(norm) != 1 || norm[0] != imageGenServedModel {
		t.Fatalf("normalizeCanonicalModelList(nano-banana aliases) = %v, want [%s]", norm, imageGenServedModel)
	}

	// 4. Verify /v1/models and /v1beta/models expose BOTH gemini-nano-banana-3 and gemini-3.1-flash-image,
	//    and a single allowlist toggle controls BOTH across account allowlist and client-key allowlist.
	hasV1Model := func(items []map[string]any, target string) bool {
		for _, m := range items {
			if id, _ := m["id"].(string); id == target {
				if kind, _ := m["kind"].(string); kind != "image" {
					t.Errorf("/v1/models entry %q missing kind=image: %+v", target, m)
				}
				return true
			}
		}
		return false
	}
	hasV1BetaModel := func(items []map[string]any, target string) bool {
		for _, m := range items {
			if name, _ := m["name"].(string); name == "models/"+target {
				return true
			}
		}
		return false
	}

	allV1 := ListModelsForAPI()
	if !hasV1Model(allV1, protocol.ImageGenNanoBanana3ModelID) || !hasV1Model(allV1, protocol.ImageGenModelID) {
		t.Fatalf("ListModelsForAPI must expose both %s and %s, got %+v", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenModelID, allV1)
	}
	allV1Beta := ListGeminiModelsForAPI()
	if !hasV1BetaModel(allV1Beta, protocol.ImageGenNanoBanana3ModelID) || !hasV1BetaModel(allV1Beta, protocol.ImageGenModelID) {
		t.Fatalf("ListGeminiModelsForAPI must expose both %s and %s, got %+v", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenModelID, allV1Beta)
	}

	// Account allowlist toggle controls both models.
	tmpDir := t.TempDir()
	origAM := GlobalAccountManager
	// Register cleanup BEFORE t.Setenv so LIFO runs t.Setenv restore first, then initConfig().
	t.Cleanup(func() {
		GlobalAccountManager = origAM
		initConfig()
		GlobalClientKeys.ResetForTest()
	})
	t.Setenv("AGY_GW_HOME", tmpDir)
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmpDir, "accounts.json"))
	t.Setenv("AGY_API_KEYS", "master-v253-key")
	initConfig()
	GlobalClientKeys.ResetForTest()

	am := NewAccountManager()
	am.Init()
	GlobalAccountManager = am

	prim, ok := am.GetAccount("primary")
	if !ok {
		t.Fatal("expected default primary account")
	}
	prim.AllowedModels = []string{"gemini-4-carbon", imageGenServedModel}
	if _, err := am.UpsertAccount(prim); err != nil {
		t.Fatalf("UpsertAccount enable imagegen: %v", err)
	}
	reqV1 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqV1Beta := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models", nil)

	fV1On, _ := am.FilterModelsForRequest(reqV1, allV1)
	fV1BetaOn, _ := am.FilterGeminiModelsForRequest(reqV1Beta, allV1Beta)
	if !hasV1Model(fV1On, protocol.ImageGenNanoBanana3ModelID) || !hasV1Model(fV1On, protocol.ImageGenModelID) {
		t.Fatalf("expected both image models exposed in /v1/models when ACL enabled, got %+v", fV1On)
	}
	if !hasV1BetaModel(fV1BetaOn, protocol.ImageGenNanoBanana3ModelID) || !hasV1BetaModel(fV1BetaOn, protocol.ImageGenModelID) {
		t.Fatalf("expected both image models exposed in /v1beta/models when ACL enabled, got %+v", fV1BetaOn)
	}

	// Disable gemini-3.1-flash-image on account -> BOTH hidden.
	prim.AllowedModels = []string{"gemini-4-carbon"}
	if _, err := am.UpsertAccount(prim); err != nil {
		t.Fatalf("UpsertAccount disable imagegen: %v", err)
	}
	fV1Off, _ := am.FilterModelsForRequest(reqV1, allV1)
	fV1BetaOff, _ := am.FilterGeminiModelsForRequest(reqV1Beta, allV1Beta)
	if hasV1Model(fV1Off, protocol.ImageGenNanoBanana3ModelID) || hasV1Model(fV1Off, protocol.ImageGenModelID) {
		t.Fatalf("expected both image models hidden in /v1/models when ACL disabled, got %+v", fV1Off)
	}
	if hasV1BetaModel(fV1BetaOff, protocol.ImageGenNanoBanana3ModelID) || hasV1BetaModel(fV1BetaOff, protocol.ImageGenModelID) {
		t.Fatalf("expected both image models hidden in /v1beta/models when ACL disabled, got %+v", fV1BetaOff)
	}

	// Re-enable on account, then verify client-key allowlist toggle controls BOTH models end-to-end via HTTP handler.
	prim.AllowedModels = []string{"gemini-4-carbon", imageGenServedModel}
	if _, err := am.UpsertAccount(prim); err != nil {
		t.Fatalf("UpsertAccount re-enable imagegen: %v", err)
	}

	enabled := true
	_, secretWithImg, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "with-img",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-carbon", "gemini-nano-banana-3"},
		Enabled:       &enabled,
	})
	if err != nil {
		t.Fatalf("Create keyWithImg: %v", err)
	}
	_, secretNoImg, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "no-img",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-carbon"},
		Enabled:       &enabled,
	})
	if err != nil {
		t.Fatalf("Create keyNoImg: %v", err)
	}

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	gwH := gs.GatewayOnlyHandler()

	fetchV1 := func(secret string) []map[string]any {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
		req.Header.Set("x-api-key", secret)
		rec := httptest.NewRecorder()
		gwH.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /v1/models status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out struct {
			Data []map[string]any `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode /v1/models: %v", err)
		}
		return out.Data
	}
	fetchV1Beta := func(secret string) []map[string]any {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models?key="+secret, nil)
		rec := httptest.NewRecorder()
		gwH.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /v1beta/models status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out struct {
			Models []map[string]any `json:"models"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode /v1beta/models: %v", err)
		}
		return out.Models
	}

	fCKImgV1 := fetchV1(secretWithImg)
	fCKImgV1B := fetchV1Beta(secretWithImg)
	if !hasV1Model(fCKImgV1, protocol.ImageGenNanoBanana3ModelID) || !hasV1Model(fCKImgV1, protocol.ImageGenModelID) {
		t.Fatalf("client key with image ACL should expose both in /v1/models, got %+v", fCKImgV1)
	}
	if !hasV1BetaModel(fCKImgV1B, protocol.ImageGenNanoBanana3ModelID) || !hasV1BetaModel(fCKImgV1B, protocol.ImageGenModelID) {
		t.Fatalf("client key with image ACL should expose both in /v1beta/models, got %+v", fCKImgV1B)
	}

	fCKNoImgV1 := fetchV1(secretNoImg)
	fCKNoImgV1B := fetchV1Beta(secretNoImg)
	if hasV1Model(fCKNoImgV1, protocol.ImageGenNanoBanana3ModelID) || hasV1Model(fCKNoImgV1, protocol.ImageGenModelID) {
		t.Fatalf("client key without image ACL must hide both in /v1/models, got %+v", fCKNoImgV1)
	}
	if hasV1BetaModel(fCKNoImgV1B, protocol.ImageGenNanoBanana3ModelID) || hasV1BetaModel(fCKNoImgV1B, protocol.ImageGenModelID) {
		t.Fatalf("client key without image ACL must hide both in /v1beta/models, got %+v", fCKNoImgV1B)
	}

	// Verify client key enforcement blocks POST /v1/chat/completions and /v1beta/models/nano-banana-3:generateContent when disallowed.
	recDenyChat := httptest.NewRecorder()
	reqDenyChat := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions",
		strings.NewReader(`{"model":"gemini-nano-banana-3","messages":[{"role":"user","content":"a cat"}]}`))
	reqDenyChat.Header.Set("Content-Type", "application/json")
	reqDenyChat.Header.Set("x-api-key", secretNoImg)
	gwH.ServeHTTP(recDenyChat, reqDenyChat)
	if recDenyChat.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for chat completions gemini-nano-banana-3 on text-only key, got %d body=%s", recDenyChat.Code, recDenyChat.Body.String())
	}

	recDenyGem := httptest.NewRecorder()
	reqDenyGem := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/nano-banana-3:generateContent?key="+secretNoImg,
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"a cat"}]}]}`))
	reqDenyGem.Header.Set("Content-Type", "application/json")
	gwH.ServeHTTP(recDenyGem, reqDenyGem)
	if recDenyGem.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for v1beta nano-banana-3 on text-only key, got %d body=%s", recDenyGem.Code, recDenyGem.Body.String())
	}
}

func TestV253_NanoBanana3AllThreeProtocolsEchoServedModel(t *testing.T) {
	setLowCgroupMemoryForTest(t)
	StopImageGenEngine()
	origTTL := imageGenIdleTTL
	imageGenIdleTTL = 30 * time.Second
	t.Cleanup(func() {
		imageGenIdleTTL = origTTL
		StopImageGenEngine()
	})

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	h := gs.GatewayOnlyHandler()

	variants := []struct {
		reqModel   string
		wantServed string
		wantLabel  string
	}{
		{"gemini-nano-banana-3", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenNanoBanana3Label},
		{"gemini-nano-banana-3-preview", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenNanoBanana3Label},
		{"nano-banana-3", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenNanoBanana3Label},
		{"nano-banana-3-preview", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenNanoBanana3Label},
		{"nano-banana", protocol.ImageGenNanoBanana3ModelID, protocol.ImageGenNanoBanana3Label},
		{"gemini-3.1-flash-image", protocol.ImageGenModelID, protocol.ImageGenModelLabel},
		{"gemini-3.1-flash-image-preview", protocol.ImageGenModelID, protocol.ImageGenModelLabel},
	}

	// 1. /v1/images/generations & /v1/images/edits
	t.Run("openai_images_generations_and_edits", func(t *testing.T) {
		samplePNG := makeDistinctTestPNG(30, 60, 90)
		sampleDataURI := "data:image/png;base64," + base64.StdEncoding.EncodeToString(samplePNG)
		for _, tc := range variants {
			body, _ := json.Marshal(map[string]any{
				"model":  tc.reqModel,
				"prompt": "a bright yellow banana on marble",
			})
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("generations(%s) status=%d body=%s", tc.reqModel, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("generations(%s) X-Agy-Served-Model=%q, want %q", tc.reqModel, got, tc.wantServed)
			}
		}

		// Also verify /v1/images/edits echoes served model for nano-banana-3.
		editBody, _ := json.Marshal(map[string]any{
			"model":  "nano-banana-3",
			"prompt": "add sunglasses",
			"image":  sampleDataURI,
		})
		reqEdit := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/edits", bytes.NewReader(editBody))
		reqEdit.Header.Set("Content-Type", "application/json")
		recEdit := httptest.NewRecorder()
		h.ServeHTTP(recEdit, reqEdit)
		if recEdit.Code != http.StatusOK {
			t.Fatalf("edits(nano-banana-3) status=%d body=%s", recEdit.Code, recEdit.Body.String())
		}
		if got := recEdit.Header().Get("X-Agy-Served-Model"); got != protocol.ImageGenNanoBanana3ModelID {
			t.Fatalf("edits(nano-banana-3) X-Agy-Served-Model=%q, want %q", got, protocol.ImageGenNanoBanana3ModelID)
		}
	})

	// 2. /v1/chat/completions non-stream and stream
	t.Run("chat_completions_non_stream_and_stream", func(t *testing.T) {
		for _, tc := range variants {
			// Non-stream
			payload, _ := json.Marshal(map[string]any{
				"model": tc.reqModel,
				"messages": []any{
					map[string]any{"role": "user", "content": "draw a tiny neon banana"},
				},
			})
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("chat non-stream(%s) status=%d body=%s", tc.reqModel, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("chat non-stream(%s) header=%q want=%q", tc.reqModel, got, tc.wantServed)
			}
			var parsed struct {
				Model string `json:"model"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil || parsed.Model != tc.wantServed {
				t.Fatalf("chat non-stream(%s) json model=%q err=%v want=%q", tc.reqModel, parsed.Model, err, tc.wantServed)
			}

			// Stream
			payloadStream, _ := json.Marshal(map[string]any{
				"model":  tc.reqModel,
				"stream": true,
				"messages": []any{
					map[string]any{"role": "user", "content": "draw a tiny neon banana"},
				},
			})
			reqS := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(payloadStream))
			reqS.Header.Set("Content-Type", "application/json")
			recS := httptest.NewRecorder()
			h.ServeHTTP(recS, reqS)
			if recS.Code != http.StatusOK {
				t.Fatalf("chat stream(%s) status=%d body=%s", tc.reqModel, recS.Code, recS.Body.String())
			}
			if got := recS.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("chat stream(%s) header=%q want=%q", tc.reqModel, got, tc.wantServed)
			}
			sawChunk := false
			sc := bufio.NewScanner(bytes.NewReader(recS.Body.Bytes()))
			sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := strings.TrimSpace(sc.Text())
				if !strings.HasPrefix(line, "data: ") || line == "data: [DONE]" {
					continue
				}
				var chunk struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &chunk); err != nil {
					t.Fatalf("chat stream(%s) bad SSE chunk json: %v", tc.reqModel, err)
				}
				if chunk.Model != tc.wantServed {
					t.Fatalf("chat stream(%s) chunk.model=%q, want %q", tc.reqModel, chunk.Model, tc.wantServed)
				}
				sawChunk = true
			}
			if !sawChunk {
				t.Fatalf("chat stream(%s) emitted no SSE chunks", tc.reqModel)
			}
		}
	})

	// 3. /v1beta GET model, :generateContent, :streamGenerateContent?alt=sse, and :streamGenerateContent (JSON array)
	t.Run("gemini_v1beta_get_generate_and_stream", func(t *testing.T) {
		gemBody := `{"contents":[{"role":"user","parts":[{"text":"draw a neon banana"}]}]}`
		for _, tc := range variants {
			// GET /v1beta/models/<id>
			reqGet := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models/"+tc.reqModel, nil)
			recGet := httptest.NewRecorder()
			h.ServeHTTP(recGet, reqGet)
			if recGet.Code != http.StatusOK {
				t.Fatalf("GET /v1beta/models/%s status=%d body=%s", tc.reqModel, recGet.Code, recGet.Body.String())
			}
			var meta map[string]any
			if err := json.Unmarshal(recGet.Body.Bytes(), &meta); err != nil {
				t.Fatalf("GET /v1beta/models/%s decode: %v", tc.reqModel, err)
			}
			if meta["name"] != "models/"+tc.reqModel || meta["baseModelId"] != tc.wantServed || meta["displayName"] != tc.wantLabel {
				t.Fatalf("GET /v1beta/models/%s unexpected meta: %+v", tc.reqModel, meta)
			}

			// POST :generateContent
			reqGen := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/"+tc.reqModel+":generateContent", strings.NewReader(gemBody))
			reqGen.Header.Set("Content-Type", "application/json")
			recGen := httptest.NewRecorder()
			h.ServeHTTP(recGen, reqGen)
			if recGen.Code != http.StatusOK {
				t.Fatalf("v1beta generateContent(%s) status=%d body=%s", tc.reqModel, recGen.Code, recGen.Body.String())
			}
			if got := recGen.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("v1beta generateContent(%s) header=%q want=%q", tc.reqModel, got, tc.wantServed)
			}
			var genResp struct {
				ModelVersion string `json:"modelVersion"`
			}
			if err := json.Unmarshal(recGen.Body.Bytes(), &genResp); err != nil || genResp.ModelVersion != tc.wantServed {
				t.Fatalf("v1beta generateContent(%s) modelVersion=%q err=%v want=%q", tc.reqModel, genResp.ModelVersion, err, tc.wantServed)
			}

			// POST :streamGenerateContent?alt=sse
			reqSSE := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/"+tc.reqModel+":streamGenerateContent?alt=sse", strings.NewReader(gemBody))
			reqSSE.Header.Set("Content-Type", "application/json")
			recSSE := httptest.NewRecorder()
			h.ServeHTTP(recSSE, reqSSE)
			if recSSE.Code != http.StatusOK {
				t.Fatalf("v1beta sse(%s) status=%d body=%s", tc.reqModel, recSSE.Code, recSSE.Body.String())
			}
			if got := recSSE.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("v1beta sse(%s) header=%q want=%q", tc.reqModel, got, tc.wantServed)
			}
			sawSSE := false
			sc := bufio.NewScanner(bytes.NewReader(recSSE.Body.Bytes()))
			sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
			for sc.Scan() {
				line := strings.TrimSpace(sc.Text())
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				var ev struct {
					ModelVersion string `json:"modelVersion"`
				}
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
					t.Fatalf("v1beta sse(%s) decode: %v", tc.reqModel, err)
				}
				if ev.ModelVersion != tc.wantServed {
					t.Fatalf("v1beta sse(%s) modelVersion=%q want=%q", tc.reqModel, ev.ModelVersion, tc.wantServed)
				}
				sawSSE = true
			}
			if !sawSSE {
				t.Fatalf("v1beta sse(%s) emitted no data frame", tc.reqModel)
			}

			// POST :streamGenerateContent (JSON array)
			reqArr := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/"+tc.reqModel+":streamGenerateContent", strings.NewReader(gemBody))
			reqArr.Header.Set("Content-Type", "application/json")
			recArr := httptest.NewRecorder()
			h.ServeHTTP(recArr, reqArr)
			if recArr.Code != http.StatusOK {
				t.Fatalf("v1beta array(%s) status=%d body=%s", tc.reqModel, recArr.Code, recArr.Body.String())
			}
			if got := recArr.Header().Get("X-Agy-Served-Model"); got != tc.wantServed {
				t.Fatalf("v1beta array(%s) header=%q want=%q", tc.reqModel, got, tc.wantServed)
			}
			var arrResp []struct {
				ModelVersion string `json:"modelVersion"`
			}
			if err := json.Unmarshal(recArr.Body.Bytes(), &arrResp); err != nil || len(arrResp) != 1 || arrResp[0].ModelVersion != tc.wantServed {
				t.Fatalf("v1beta array(%s) modelVersion=%+v err=%v want=%q", tc.reqModel, arrResp, err, tc.wantServed)
			}
		}
	})
}

func TestV253_IsRetryableImageGenCapacityErrorMatrix(t *testing.T) {
	cases := []struct {
		name string
		err  *imageGenError
		want bool
	}{
		{"nil", nil, false},
		{"503_overloaded", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "overloaded", Message: "upstream busy"}, true},
		{"503_overloaded_error", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "overloaded_error", Message: "upstream busy"}, true},
		{"503_no_capacity", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "api_error", Message: "UNAVAILABLE: No capacity available for model"}, true},
		{"503_model_capacity_exhausted", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "api_error", Message: "MODEL_CAPACITY_EXHAUSTED: try again"}, true},
		{"503_empty_model_cache_recycle_code", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "engine_empty_model_cache_recycle", Message: "No capacity"}, false},
		{"503_empty_model_cache_recycle_msg", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "overloaded", Message: "ws-imagegen (ENGINE_EMPTY_MODEL_CACHE_RECYCLE); recycling"}, false},
		{"503_tos_circuit_breaker", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrType: "tos_circuit_breaker", ErrCode: "tos_circuit_breaker", Message: "No capacity"}, false},
		{"503_generic_unrelated", &imageGenError{StatusCode: http.StatusServiceUnavailable, ErrCode: "service_unavailable", Message: "gateway shutting down"}, false},
		{"429_quota", &imageGenError{StatusCode: http.StatusTooManyRequests, ErrCode: "rate_limit_error", Message: "MODEL_CAPACITY_EXHAUSTED quota"}, false},
		{"400_safety", &imageGenError{StatusCode: http.StatusBadRequest, ErrCode: "content_policy_violation", Message: "safety policy"}, false},
		{"401_auth", &imageGenError{StatusCode: http.StatusUnauthorized, ErrCode: "authentication_error", Message: "overloaded"}, false},
		{"403_forbidden", &imageGenError{StatusCode: http.StatusForbidden, ErrCode: "permission_error", Message: "no capacity"}, false},
		{"499_canceled", &imageGenError{StatusCode: 499, ErrCode: "request_cancelled", Message: "overloaded"}, false},
		{"502_bad_gateway", &imageGenError{StatusCode: http.StatusBadGateway, ErrCode: "image_generation_failed", Message: "no capacity"}, false},
	}
	for _, tc := range cases {
		if got := isRetryableImageGenCapacityError(tc.err); got != tc.want {
			t.Errorf("%s: isRetryableImageGenCapacityError(%+v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
}

func readFakeImageGenAttemptCount(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("read attempt file %s: %v", path, err)
	}
	n := 0
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) != "" {
			n++
		}
	}
	return n
}

func TestV253_ImageGenTransientCapacity503RetryAndBackoff(t *testing.T) {
	setLowCgroupMemoryForTest(t)
	StopImageGenEngine()

	origMaxRetries := imageGenCapacityMaxRetries
	origBackoffs := imageGenCapacityRetryBackoffs
	origIdleTTL := imageGenIdleTTL
	imageGenCapacityMaxRetries = 2
	imageGenCapacityRetryBackoffs = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}
	imageGenIdleTTL = 30 * time.Second
	t.Cleanup(func() {
		imageGenCapacityMaxRetries = origMaxRetries
		imageGenCapacityRetryBackoffs = origBackoffs
		imageGenIdleTTL = origIdleTTL
		StopImageGenEngine()
	})

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	h := gs.GatewayOnlyHandler()

	// Set a shared attempt log file BEFORE starting ws-imagegen so fakeacp inherits it and we can truncate between subtests.
	attFile := filepath.Join(t.TempDir(), "attempts.jsonl")
	t.Setenv("FAKE_IMAGEGEN_ATTEMPT_FILE", attFile)
	resetAttempts := func() {
		_ = os.WriteFile(attFile, nil, 0600)
	}

	// Warm engine once and record its generation so we can assert capacity 503 never triggers needless recycle.
	reqWarm := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
		strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"warmup banana"}`))
	reqWarm.Header.Set("Content-Type", "application/json")
	recWarm := httptest.NewRecorder()
	h.ServeHTTP(recWarm, reqWarm)
	if recWarm.Code != http.StatusOK || !GlobalImageGen.IsWarm() {
		t.Fatalf("warmup failed: code=%d warm=%v body=%s", recWarm.Code, GlobalImageGen.IsWarm(), recWarm.Body.String())
	}
	warmGen := GlobalImageGen.eng.CurrentGen()

	t.Run("503_once_retries_and_succeeds_without_recycle", func(t *testing.T) {
		resetAttempts()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_ONCE:k1] sunset"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 after 1 retry, got %d: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("X-Agy-Served-Model"); got != protocol.ImageGenNanoBanana3ModelID {
			t.Fatalf("expected X-Agy-Served-Model=%s, got %q", protocol.ImageGenNanoBanana3ModelID, got)
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 2 {
			t.Fatalf("expected 2 attempts for 503_ONCE, got %d", gotAtt)
		}
		GlobalImageGen.mu.Lock()
		ce := GlobalImageGen.consecutiveErrors
		GlobalImageGen.mu.Unlock()
		if ce != 0 || !GlobalImageGen.IsWarm() || GlobalImageGen.eng.CurrentGen() != warmGen {
			t.Fatalf("expected engine warm on same gen %d with consecutiveErrors=0, got warm=%v gen=%d ce=%d",
				warmGen, GlobalImageGen.IsWarm(), GlobalImageGen.eng.CurrentGen(), ce)
		}
	})

	t.Run("503_twice_retries_twice_and_succeeds_without_recycle", func(t *testing.T) {
		resetAttempts()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_TWICE:k2] sunrise"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 after 2 retries, got %d: %s", rec.Code, rec.Body.String())
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 3 {
			t.Fatalf("expected 3 attempts for 503_TWICE, got %d", gotAtt)
		}
		GlobalImageGen.mu.Lock()
		ce := GlobalImageGen.consecutiveErrors
		GlobalImageGen.mu.Unlock()
		if ce != 0 || !GlobalImageGen.IsWarm() || GlobalImageGen.eng.CurrentGen() != warmGen {
			t.Fatalf("expected engine warm on same gen %d with consecutiveErrors=0, got warm=%v gen=%d ce=%d",
				warmGen, GlobalImageGen.IsWarm(), GlobalImageGen.eng.CurrentGen(), ce)
		}
	})

	t.Run("503_always_exhausts_max_retries_without_poisoning_engine", func(t *testing.T) {
		resetAttempts()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_ALWAYS] overload"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 after exhausting retries, got %d: %s", rec.Code, rec.Body.String())
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 3 {
			t.Fatalf("expected 3 attempts (1 initial + 2 retries), got %d", gotAtt)
		}
		GlobalImageGen.mu.Lock()
		ce := GlobalImageGen.consecutiveErrors
		GlobalImageGen.mu.Unlock()
		if ce != 0 {
			t.Fatalf("transient capacity 503 must NOT increment consecutiveErrors, got %d", ce)
		}
		if !GlobalImageGen.IsWarm() || GlobalImageGen.eng.CurrentGen() != warmGen {
			t.Fatalf("transient capacity 503 must NOT recycle warm engine (gen %d), got warm=%v gen=%d",
				warmGen, GlobalImageGen.IsWarm(), GlobalImageGen.eng.CurrentGen())
		}
	})

	t.Run("ctx_cancel_during_backoff_aborts_immediately", func(t *testing.T) {
		resetAttempts()
		prevBackoffs := imageGenCapacityRetryBackoffs
		imageGenCapacityRetryBackoffs = []time.Duration{5 * time.Second, 5 * time.Second}
		defer func() { imageGenCapacityRetryBackoffs = prevBackoffs }()

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(60 * time.Millisecond)
			cancel()
		}()
		start := time.Now()
		_, imgErr := GlobalImageGen.generateOne(ctx, "[FAKE_IMAGEGEN_503_ALWAYS] cancel me", "img_cancel_backoff", "1:1", nil, "jpeg")
		elapsed := time.Since(start)
		if imgErr == nil || imgErr.StatusCode != 499 {
			t.Fatalf("expected 499 request_cancelled on ctx cancel during backoff, got %+v", imgErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("expected prompt abort on ctx cancel during 5s backoff, took %s", elapsed)
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 1 {
			t.Fatalf("expected exactly 1 attempt before backoff cancel, got %d", gotAtt)
		}
	})

	t.Run("no_retry_on_429_quota_or_400_safety", func(t *testing.T) {
		resetAttempts()
		reqQ := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_QUOTA] quota hit"}`))
		reqQ.Header.Set("Content-Type", "application/json")
		recQ := httptest.NewRecorder()
		h.ServeHTTP(recQ, reqQ)
		if recQ.Code != http.StatusTooManyRequests {
			t.Fatalf("expected 429 for quota, got %d: %s", recQ.Code, recQ.Body.String())
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 1 {
			t.Fatalf("429 quota MUST NOT retry; expected 1 attempt, got %d", gotAtt)
		}

		resetAttempts()
		reqS := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_SAFETY] blocked"}`))
		reqS.Header.Set("Content-Type", "application/json")
		recS := httptest.NewRecorder()
		h.ServeHTTP(recS, reqS)
		if recS.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for safety, got %d: %s", recS.Code, recS.Body.String())
		}
		if gotAtt := readFakeImageGenAttemptCount(t, attFile); gotAtt != 1 {
			t.Fatalf("400 safety MUST NOT retry; expected 1 attempt, got %d", gotAtt)
		}
	})
}

func TestV253_ClassifyImageGenErrorCarbonHardening(t *testing.T) {
	// 1. Client context.Canceled MUST win over prior toolErrors (never misclassify as 503/429/400).
	canceledErr := classifyImageGenError(
		context.Canceled,
		[]string{"UNAVAILABLE (code 503): No capacity available for model gemini-nano-banana-3 on the server"},
		"",
	)
	if canceledErr.StatusCode != 499 || canceledErr.ErrCode != "request_cancelled" {
		t.Fatalf("expected 499 request_cancelled when rpcErr is context.Canceled, got %+v", canceledErr)
	}
	if isRetryableImageGenCapacityError(canceledErr) {
		t.Fatalf("499 request_cancelled must never be retryable")
	}

	// 2. Non-capacity errors containing "503" (auth, generic 503, idle timeout .503s, UUID with 503)
	// MUST NOT be classified as overloaded_error or retried as capacity overload.
	nonCapacity := []struct {
		name     string
		errText  string
		wantCode int
	}{
		{
			name:     "auth_503_not_authenticated",
			errText:  "HTTP 503: NOT_AUTHENTICATED",
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "auth_503_oauth_refresh",
			errText:  "code 503: oauth token refresh failed",
			wantCode: http.StatusUnauthorized,
		},
		{
			name:     "verification_required_503",
			errText:  "HTTP 503: verification_required please verify account",
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "generic_503_shutdown",
			errText:  "503 Service Unavailable: backend shutting down",
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name:     "rpc_idle_timeout_ending_503s",
			errText:  "ACP RPC session/prompt timed out after 3m0s idle (total 3m0.503s)",
			wantCode: http.StatusGatewayTimeout,
		},
		{
			name:     "artifact_error_uuid_with_503",
			errText:  "no generated image artifact found for session 019412a8-503b-4c00-8000-000000000001",
			wantCode: http.StatusBadGateway,
		},
	}
	for _, tc := range nonCapacity {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyImageGenError(errors.New(tc.errText), nil, "")
			if got.StatusCode != tc.wantCode {
				t.Fatalf("status=%d, want %d (got=%+v)", got.StatusCode, tc.wantCode, got)
			}
			if got.ErrCode == "overloaded_error" || isRetryableImageGenCapacityError(got) {
				t.Fatalf("non-capacity error %q must NOT be overloaded/retryable: %+v", tc.errText, got)
			}
		})
	}

	// 3. Genuine upstream capacity 503 MUST classify as overloaded_error and be retryable.
	capErr := classifyImageGenError(
		nil,
		[]string{"transport error (Unavailable, HTTP 503): No capacity available for model gemini-nano-banana-3 on the server"},
		"",
	)
	if capErr.StatusCode != http.StatusServiceUnavailable || capErr.ErrCode != "overloaded_error" || !isRetryableImageGenCapacityError(capErr) {
		t.Fatalf("expected retryable 503 overloaded_error for genuine capacity error, got %+v", capErr)
	}
}
