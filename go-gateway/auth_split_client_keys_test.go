package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func setupAuthSplitTestEnv(t *testing.T) (am *AccountManager, gs *GatewayServer, tmpDir string) {
	t.Helper()
	am, _ = setupRound3AccountTestEnv(t)
	tmpDir = t.TempDir()
	ckFile := filepath.Join(tmpDir, "client_keys.json")
	t.Setenv("AGY_CLIENT_KEYS_FILE", ckFile)
	GlobalClientKeys.ResetForTest()
	t.Cleanup(func() {
		GlobalClientKeys.ResetForTest()
		initConfig()
		apiKeys = loadAPIKeys()
	})
	gs = NewGatewayServerWithDeps(newMockAcpEngine(), &mockSessionStore{})
	t.Cleanup(func() {
		gs.Close()
	})
	return am, gs, tmpDir
}

func TestAuthSplit_DashboardPasswordIsolatesAdminAndDataPlanes(t *testing.T) {
	_, gs, tmpDir := setupAuthSplitTestEnv(t)
	gwOnly := gs.GatewayOnlyHandler()
	dashOnly := gs.DashboardOnlyHandler()

	adminPass := "adm-CorrectHorseBatteryStaple-99"
	masterKey := "sk-master-dataplane-only-77"
	t.Setenv("AGY_DASHBOARD_PASSWORD", adminPass)
	t.Setenv("AGY_API_KEYS", masterKey)
	initConfig()

	if got := dashboardAuthMode(); got != "dashboard-password" {
		t.Fatalf("expected dashboardAuthMode=dashboard-password, got %q", got)
	}
	if !dashboardAuthEnabled() || !dataPlaneAuthEnabled() {
		t.Fatal("expected both dashboard and data-plane auth enabled")
	}

	// 1. Admin password unlocks :18891 (via x-api-key, Bearer, and HTTP Basic), while master API key is strictly 401.
	for _, adminPath := range []string{"/", "/dashboard", "/api/dashboard?local_only=1", "/api/accounts", "/api/client-keys", "/api/upgrade", "/metrics", "/health"} {
		reqMaster := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+adminPath, nil)
		reqMaster.Host = "127.0.0.1:18891"
		reqMaster.Header.Set("x-api-key", masterKey)
		recMaster := httptest.NewRecorder()
		dashOnly.ServeHTTP(recMaster, reqMaster)
		if recMaster.Code != http.StatusUnauthorized {
			t.Fatalf("expected master API key to get 401 on :18891 %s when AGY_DASHBOARD_PASSWORD is set, got %d", adminPath, recMaster.Code)
		}

		reqAdmin := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+adminPath, nil)
		reqAdmin.Host = "127.0.0.1:18891"
		reqAdmin.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("admin:"+adminPass)))
		recAdmin := httptest.NewRecorder()
		dashOnly.ServeHTTP(recAdmin, reqAdmin)
		if recAdmin.Code != http.StatusOK {
			t.Fatalf("expected AGY_DASHBOARD_PASSWORD Basic auth to get 200 on :18891 %s, got %d: %s", adminPath, recAdmin.Code, recAdmin.Body.String())
		}
	}

	// 2. Admin password is NOT accepted on :18890 data plane; master API key works on :18890.
	reqDataWithAdmin := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqDataWithAdmin.Host = "127.0.0.1:18890"
	reqDataWithAdmin.Header.Set("Authorization", "Bearer "+adminPass)
	recDataAdmin := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDataAdmin, reqDataWithAdmin)
	if recDataAdmin.Code != http.StatusUnauthorized {
		t.Fatalf("expected AGY_DASHBOARD_PASSWORD to be rejected with 401 on :18890 /v1/models, got %d", recDataAdmin.Code)
	}

	reqDataMaster := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqDataMaster.Host = "127.0.0.1:18890"
	reqDataMaster.Header.Set("Authorization", "Bearer "+masterKey)
	recDataMaster := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDataMaster, reqDataMaster)
	if recDataMaster.Code != http.StatusOK {
		t.Fatalf("expected master API key to get 200 on :18890 /v1/models, got %d", recDataMaster.Code)
	}

	// Shared health aliases on the API listener use data-plane authentication.
	for _, path := range []string{"/health", "/v1/health"} {
		for _, tc := range []struct {
			key  string
			want int
		}{{masterKey, http.StatusOK}, {adminPass, http.StatusUnauthorized}} {
			req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890"+path, nil)
			req.Header.Set("x-api-key", tc.key)
			rec := httptest.NewRecorder()
			gwOnly.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("gateway %s got %d, want %d", path, rec.Code, tc.want)
			}
		}
	}

	// 3. sha256:<hex> digest and AGY_DASHBOARD_PASSWORD_FILE support + fail-closed on malformed/unreadable file.
	filePass := "file-admin-pass-2026"
	hashPass := "hash-only-admin-pass-2026"
	sum := sha256.Sum256([]byte(hashPass))
	pwFile := filepath.Join(tmpDir, "dash_pw.txt")
	if err := os.WriteFile(pwFile, []byte("# comment\n"+filePass+"\nsha256:"+hex.EncodeToString(sum[:])+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD_FILE", pwFile)
	initConfig()

	for _, okPw := range []string{filePass, hashPass} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/client-keys", nil)
		req.Host = "127.0.0.1:18891"
		req.Header.Set("x-api-key", okPw)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected password from AGY_DASHBOARD_PASSWORD_FILE to succeed, got %d", rec.Code)
		}
	}

	// Malformed sha256 digest fails closed even with otherwise valid password.
	t.Setenv("AGY_DASHBOARD_PASSWORD", "sha256:not-valid-hex")
	initConfig()
	reqFailClosed := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/client-keys", nil)
	reqFailClosed.Host = "127.0.0.1:18891"
	reqFailClosed.Header.Set("x-api-key", filePass)
	recFailClosed := httptest.NewRecorder()
	dashOnly.ServeHTTP(recFailClosed, reqFailClosed)
	if recFailClosed.Code != http.StatusUnauthorized {
		t.Fatalf("expected malformed AGY_DASHBOARD_PASSWORD digest to fail closed (401), got %d", recFailClosed.Code)
	}
}

func TestAuthSplit_LegacyFallbackAndUnauthenticatedIssuanceGuard(t *testing.T) {
	_, gs, _ := setupAuthSplitTestEnv(t)
	dashOnly := gs.DashboardOnlyHandler()

	// 1. Legacy fallback: no AGY_DASHBOARD_PASSWORD, AGY_API_KEYS set -> master key works on :18891.
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD_FILE", "")
	t.Setenv("AGY_API_KEYS", "legacy-master-key-123")
	initConfig()

	if got := dashboardAuthMode(); got != "legacy-master-key" {
		t.Fatalf("expected legacy-master-key mode, got %q", got)
	}
	reqLegacy := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/client-keys", nil)
	reqLegacy.Host = "127.0.0.1:18891"
	reqLegacy.Header.Set("x-api-key", "legacy-master-key-123")
	recLegacy := httptest.NewRecorder()
	dashOnly.ServeHTTP(recLegacy, reqLegacy)
	if recLegacy.Code != http.StatusOK {
		t.Fatalf("expected legacy master key to access :18891 when AGY_DASHBOARD_PASSWORD unset, got %d", recLegacy.Code)
	}

	// 2. Completely unauthenticated mode: POST /api/client-keys refuses to mint keys until admin auth is configured.
	t.Setenv("AGY_API_KEYS", "")
	initConfig()
	if got := dashboardAuthMode(); got != "disabled" {
		t.Fatalf("expected disabled mode, got %q", got)
	}
	reqMintOpen := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/client-keys", strings.NewReader(`{"name":"should-fail"}`))
	reqMintOpen.Host = "127.0.0.1:18891"
	reqMintOpen.Header.Set("Content-Type", "application/json")
	reqMintOpen.Header.Set("X-Agy-Requested-With", "dashboard")
	reqMintOpen.Header.Set("Origin", "http://127.0.0.1:18891")
	recMintOpen := httptest.NewRecorder()
	dashOnly.ServeHTTP(recMintOpen, reqMintOpen)
	if recMintOpen.Code != http.StatusForbidden {
		t.Fatalf("expected 403 refusing client key issuance when dashboard auth is disabled, got %d: %s", recMintOpen.Code, recMintOpen.Body.String())
	}
}

func TestClientKeys_LifecycleIsolationScopesAllowlistsAndChildForwarding(t *testing.T) {
	am, gs, tmpDir := setupAuthSplitTestEnv(t)
	gwOnly := gs.GatewayOnlyHandler()
	dashOnly := gs.DashboardOnlyHandler()

	// Configure ONLY AGY_DASHBOARD_PASSWORD (zero static AGY_API_KEYS!).
	adminPass := "only-dashboard-admin-secret"
	t.Setenv("AGY_DASHBOARD_PASSWORD", adminPass)
	t.Setenv("AGY_API_KEYS", "")
	initConfig()

	if dataPlaneAuthEnabled() {
		t.Fatal("expected dataPlaneAuthEnabled=false before any client key or AGY_API_KEYS is configured")
	}

	// Create group "vip-grp" containing acct-b
	accB, _ := am.GetAccount("acct-b")
	accB.Groups = []string{"vip-grp"}
	if _, err := am.UpsertAccount(accB); err != nil {
		t.Fatalf("upsert acct-b: %v", err)
	}
	if _, err := am.UpsertGroup(AccountGroup{
		ID:            "vip-grp",
		Label:         "VIP Group",
		Strategy:      RouteStrategyFillFirst,
		AllowedModels: []string{"gemini-3.8-flash", "gemini-4-neon"},
	}); err != nil {
		t.Fatalf("upsert vip-grp: %v", err)
	}

	// Mount mock child worker on acct-b to verify loopback auth header replacement & URL key scrubbing.
	var childHits atomic.Int32
	var seenChildAuthHeader atomic.Value
	var seenChildRawQuery atomic.Value
	var seenChildPath atomic.Value
	mountMockChildWorker(t, am, "acct-b", func(w http.ResponseWriter, r *http.Request) {
		childHits.Add(1)
		seenChildAuthHeader.Store(r.Header.Get("x-api-key") + "|" + r.Header.Get("Authorization") + "|" + r.Header.Get("x-goog-api-key"))
		seenChildRawQuery.Store(r.URL.RawQuery)
		seenChildPath.Store(r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"OK_FROM_CHILD"}]}}]}`))
	})

	// CSRF / Origin guard on POST /api/client-keys
	for _, badCase := range []struct {
		name   string
		xr     string
		origin string
	}{
		{"missing-csrf-header", "", "http://127.0.0.1:18891"},
		{"cross-origin", "dashboard", "https://evil.example"},
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/client-keys", strings.NewReader(`{"name":"csrf-test"}`))
		req.Host = "127.0.0.1:18891"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-api-key", adminPass)
		if badCase.xr != "" {
			req.Header.Set("X-Agy-Requested-With", badCase.xr)
		}
		if badCase.origin != "" {
			req.Header.Set("Origin", badCase.origin)
		}
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: expected 403 from CSRF/Origin guard, got %d", badCase.name, rec.Code)
		}
	}

	dashJSON := func(method, path string, body any) (int, map[string]any) {
		var rdr *bytes.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			rdr = bytes.NewReader(b)
		} else {
			rdr = bytes.NewReader(nil)
		}
		req := httptest.NewRequest(method, "http://127.0.0.1:18891"+path, rdr)
		req.Host = "127.0.0.1:18891"
		req.Header.Set("x-api-key", adminPass)
		req.Header.Set("X-Agy-Requested-With", "dashboard")
		req.Header.Set("Origin", "http://127.0.0.1:18891")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}

	// 1. Issue a global client key restricted to gemini-3.8-flash
	code, createdGlobal := dashJSON(http.MethodPost, "/api/client-keys", map[string]any{
		"name":          "laptop-client",
		"notes":         "restricted flash key",
		"scope":         "global",
		"allowedModels": []string{"gemini-3.8-flash"},
	})
	if code != http.StatusOK || createdGlobal["ok"] != true {
		t.Fatalf("create global client key failed (%d): %+v", code, createdGlobal)
	}
	globalSecret, _ := createdGlobal["secret"].(string)
	globalKeyObj, _ := createdGlobal["key"].(map[string]any)
	globalID, _ := globalKeyObj["id"].(string)
	if !strings.HasPrefix(globalSecret, ClientKeyPrefix) || globalID == "" {
		t.Fatalf("unexpected secret=%q id=%q", globalSecret, globalID)
	}
	if _, leakedHash := globalKeyObj["hash"]; leakedHash {
		t.Fatalf("PublicView must never expose hash: %+v", globalKeyObj)
	}

	// Issuing 1 client key immediately turns data-plane auth ON even with AGY_API_KEYS=""!
	if !dataPlaneAuthEnabled() {
		t.Fatal("expected dataPlaneAuthEnabled=true after issuing first client key")
	}
	reqAnon := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqAnon.Host = "127.0.0.1:18890"
	recAnon := httptest.NewRecorder()
	gwOnly.ServeHTTP(recAnon, reqAnon)
	if recAnon.Code != http.StatusUnauthorized {
		t.Fatalf("expected anonymous :18890 request to get 401 once a client key exists, got %d", recAnon.Code)
	}

	// Verify persisted file has 0600 permissions and NEVER contains the plaintext secret.
	ckBytes, err := os.ReadFile(filepath.Join(tmpDir, "client_keys.json"))
	if err != nil {
		t.Fatalf("read client_keys.json: %v", err)
	}
	if strings.Contains(string(ckBytes), globalSecret) {
		t.Fatal("SECURITY VIOLATION: client_keys.json persisted plaintext secret!")
	}
	if st, err := os.Stat(filepath.Join(tmpDir, "client_keys.json")); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on client_keys.json, got %v (err=%v)", st.Mode().Perm(), err)
	}

	// 2. Client key MUST strictly get 401 on ALL :18891 admin endpoints (and even if dashboard auth were disabled!)
	for _, adminPath := range []string{"/", "/api/dashboard?local_only=1", "/api/accounts", "/api/client-keys", "/api/upgrade", "/metrics"} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+adminPath, nil)
		req.Host = "127.0.0.1:18891"
		req.Header.Set("Authorization", "Bearer "+globalSecret)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("SECURITY VIOLATION: client key accessed :18891 %s (status %d)", adminPath, rec.Code)
		}
	}
	// Also test open-dashboard edge case: even if AGY_DASHBOARD_PASSWORD is cleared, presenting a client key to :18891 still returns 401.
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	initConfig()
	reqOpenDashWithCK := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/dashboard?local_only=1", nil)
	reqOpenDashWithCK.Host = "127.0.0.1:18891"
	reqOpenDashWithCK.Header.Set("Authorization", "Bearer "+globalSecret)
	recOpenDashWithCK := httptest.NewRecorder()
	dashOnly.ServeHTTP(recOpenDashWithCK, reqOpenDashWithCK)
	if recOpenDashWithCK.Code != http.StatusUnauthorized {
		t.Fatalf("expected client key to be rejected with 401 on :18891 even when dashboard auth is disabled, got %d", recOpenDashWithCK.Code)
	}
	t.Setenv("AGY_DASHBOARD_PASSWORD", adminPass)
	initConfig()

	// 3. Global client key model allowlist filtering & enforcement on /v1/* and /v1beta/*
	reqModels := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqModels.Host = "127.0.0.1:18890"
	reqModels.Header.Set("Authorization", "Bearer "+globalSecret)
	recModels := httptest.NewRecorder()
	gwOnly.ServeHTTP(recModels, reqModels)
	if recModels.Code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/models with client key, got %d", recModels.Code)
	}
	if !strings.Contains(recModels.Body.String(), `"gemini-4-hydrogen"`) || strings.Contains(recModels.Body.String(), `"gemini-4-carbon"`) {
		t.Fatalf("expected /v1/models filtered strictly to gemini-4-hydrogen (aliased from gemini-3.8-flash), got %s", recModels.Body.String())
	}

	// Disallowed model on POST /v1/messages -> 403 model_not_allowed
	reqDenyMsg := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-4-carbon","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	reqDenyMsg.Host = "127.0.0.1:18890"
	reqDenyMsg.Header.Set("Content-Type", "application/json")
	reqDenyMsg.Header.Set("x-api-key", globalSecret)
	recDenyMsg := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDenyMsg, reqDenyMsg)
	if recDenyMsg.Code != http.StatusForbidden || !strings.Contains(recDenyMsg.Body.String(), "model_not_allowed") {
		t.Fatalf("expected 403 model_not_allowed for disallowed model, got %d: %s", recDenyMsg.Code, recDenyMsg.Body.String())
	}

	// Disallowed model on GET /v1beta/models/gemini-4-carbon -> 403
	reqDenyGemGet := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models/gemini-4-carbon?key="+globalSecret, nil)
	reqDenyGemGet.Host = "127.0.0.1:18890"
	recDenyGemGet := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDenyGemGet, reqDenyGemGet)
	if recDenyGemGet.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on GET /v1beta/models/gemini-4-carbon for restricted client key, got %d: %s", recDenyGemGet.Code, recDenyGemGet.Body.String())
	}

	// Verify GET /api/client-keys lists lastUsedAt without secret or hash
	codeList, listResp := dashJSON(http.MethodGet, "/api/client-keys", nil)
	if codeList != http.StatusOK || strings.Contains(mustJSON(listResp), globalSecret) {
		t.Fatalf("GET /api/client-keys failed or leaked secret: %d %+v", codeList, listResp)
	}
	listedKeys, _ := listResp["keys"].([]any)
	if len(listedKeys) != 1 {
		t.Fatalf("expected 1 listed client key, got %d", len(listedKeys))
	}
	firstListed, _ := listedKeys[0].(map[string]any)
	if firstListed["lastUsedAt"] == nil || firstListed["lastUsedAt"] == "" {
		t.Fatalf("expected lastUsedAt populated after data-plane call, got %+v", firstListed)
	}

	// 4. Toggle disable -> 401 on :18890 AND data-plane stays locked (never silently reopens to anonymous!)
	codeTog, _ := dashJSON(http.MethodPost, "/api/client-keys/toggle", map[string]any{"id": globalID, "enabled": false})
	if codeTog != http.StatusOK {
		t.Fatalf("toggle disable failed: %d", codeTog)
	}
	reqDisabled := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqDisabled.Host = "127.0.0.1:18890"
	reqDisabled.Header.Set("Authorization", "Bearer "+globalSecret)
	recDisabled := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDisabled, reqDisabled)
	if recDisabled.Code != http.StatusUnauthorized {
		t.Fatalf("expected disabled client key to get 401, got %d", recDisabled.Code)
	}
	recStillLocked := httptest.NewRecorder()
	gwOnly.ServeHTTP(recStillLocked, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil))
	if recStillLocked.Code != http.StatusUnauthorized {
		t.Fatalf("disabling the only client key must NOT reopen anonymous data-plane access, got %d", recStillLocked.Code)
	}

	// 5. Account-scoped client key -> routes to acct-b child worker using internal childLoopbackKey, blocks X-Agy-Account override
	codeAcc, createdAccKey := dashJSON(http.MethodPost, "/api/client-keys", map[string]any{
		"name":    "acct-b-client",
		"scope":   "account",
		"scopeId": "acct-b",
	})
	if codeAcc != http.StatusOK {
		t.Fatalf("create account-scoped key failed: %d %+v", codeAcc, createdAccKey)
	}
	accSecret, _ := createdAccKey["secret"].(string)

	reqOverride := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqOverride.Host = "127.0.0.1:18890"
	reqOverride.Header.Set("x-api-key", accSecret)
	reqOverride.Header.Set("X-Agy-Account", "primary")
	recOverride := httptest.NewRecorder()
	gwOnly.ServeHTTP(recOverride, reqOverride)
	if recOverride.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when X-Agy-Account tries to override account-scoped client key, got %d", recOverride.Code)
	}

	reqChild := httptest.NewRequest(http.MethodPost,
		"http://127.0.0.1:18890/v1beta/models/gemini-3.8-flash:generateContent/key="+accSecret+"?key="+accSecret+"&alt=json",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}`))
	reqChild.Host = "127.0.0.1:18890"
	reqChild.Header.Set("Content-Type", "application/json")
	recChild := httptest.NewRecorder()
	gwOnly.ServeHTTP(recChild, reqChild)
	if recChild.Code != http.StatusOK || childHits.Load() != 1 {
		t.Fatalf("expected 200 routed to acct-b child worker, got code=%d hits=%d body=%s", recChild.Code, childHits.Load(), recChild.Body.String())
	}
	gotChildHdr, _ := seenChildAuthHeader.Load().(string)
	gotChildQuery, _ := seenChildRawQuery.Load().(string)
	gotChildPath, _ := seenChildPath.Load().(string)
	if strings.Contains(gotChildHdr, accSecret) || !strings.HasPrefix(gotChildHdr, am.childLoopbackKey+"||") {
		t.Fatalf("expected child worker to receive internal childLoopbackKey only, got %q", gotChildHdr)
	}
	if strings.Contains(gotChildQuery, accSecret) || gotChildQuery != "alt=json" || strings.Contains(gotChildPath, "/key=") {
		t.Fatalf("expected URL key stripped before forwarding to child worker, got path=%q query=%q", gotChildPath, gotChildQuery)
	}

	// 6. Group-scoped client key -> fails closed if group is subsequently deleted
	codeGrp, createdGrpKey := dashJSON(http.MethodPost, "/api/client-keys", map[string]any{
		"name":    "vip-grp-client",
		"scope":   "group",
		"scopeId": "vip-grp",
	})
	if codeGrp != http.StatusOK {
		t.Fatalf("create group-scoped key failed: %d %+v", codeGrp, createdGrpKey)
	}
	grpSecret, _ := createdGrpKey["secret"].(string)
	grpKeyID, _ := createdGrpKey["key"].(map[string]any)["id"].(string)

	if err := am.DeleteGroup("vip-grp"); err != nil {
		t.Fatalf("DeleteGroup failed: %v", err)
	}
	reqDeletedGrp := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-3.8-flash","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	reqDeletedGrp.Host = "127.0.0.1:18890"
	reqDeletedGrp.Header.Set("Content-Type", "application/json")
	reqDeletedGrp.Header.Set("Authorization", "Bearer "+grpSecret)
	recDeletedGrp := httptest.NewRecorder()
	gwOnly.ServeHTTP(recDeletedGrp, reqDeletedGrp)
	if recDeletedGrp.Code != http.StatusForbidden {
		t.Fatalf("expected group-scoped client key for deleted group to fail closed with 403, got %d: %s", recDeletedGrp.Code, recDeletedGrp.Body.String())
	}

	// Update group key -> global scope + unrestricted models, then revoke delete
	codeUpd, _ := dashJSON(http.MethodPost, "/api/client-keys/update", map[string]any{
		"id":      grpKeyID,
		"name":    "promoted-global",
		"scope":   "global",
		"enabled": true,
	})
	if codeUpd != http.StatusOK {
		t.Fatalf("update client key failed: %d", codeUpd)
	}
	codeDel, _ := dashJSON(http.MethodDelete, "/api/client-keys?id="+grpKeyID, nil)
	if codeDel != http.StatusOK {
		t.Fatalf("delete client key failed: %d", codeDel)
	}
	reqRevoked := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqRevoked.Host = "127.0.0.1:18890"
	reqRevoked.Header.Set("Authorization", "Bearer "+grpSecret)
	recRevoked := httptest.NewRecorder()
	gwOnly.ServeHTTP(recRevoked, reqRevoked)
	if recRevoked.Code != http.StatusUnauthorized {
		t.Fatalf("expected revoked client key to get 401, got %d", recRevoked.Code)
	}

	// 7. Corrupt client_keys.json fails closed on data plane
	if err := os.WriteFile(filepath.Join(tmpDir, "client_keys.json"), []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	GlobalClientKeys.ResetForTest()
	reqCorrupt := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqCorrupt.Host = "127.0.0.1:18890"
	reqCorrupt.Header.Set("x-api-key", accSecret)
	recCorrupt := httptest.NewRecorder()
	gwOnly.ServeHTTP(recCorrupt, reqCorrupt)
	if recCorrupt.Code != http.StatusUnauthorized {
		t.Fatalf("expected corrupt client_keys.json to fail closed (401), got %d", recCorrupt.Code)
	}
}

func TestAuthSplit_SecretRedactionAndSubprocessEnvHygiene(t *testing.T) {
	redacted := gwcfg.RedactSecretsInString("leaked key agy-ck-AbCdEfGh1234567890, child agy-child-9988776655443322, probe agy-probe-0123456789abcdef0123456789abcdef0123456789abcdef")
	if strings.Contains(redacted, "AbCdEfGh1234567890") ||
		strings.Contains(redacted, "9988776655443322") ||
		strings.Contains(redacted, "0123456789abcdef0123456789abcdef0123456789abcdef") {
		t.Fatalf("expected agy-ck-*, agy-child-*, and agy-probe-* tokens to be redacted, got %q", redacted)
	}
	for _, kv := range []string{
		"AGY_DASHBOARD_PASSWORD=super-secret",
		"AGY_DASHBOARD_PASSWORD_FILE=/data/dash_pw.txt",
		"AGY_CLIENT_KEYS_FILE=/data/client_keys.json",
		"AGY_UPSTREAM_PROXY=http://u:p@127.0.0.1:7890",
		"AGY_DASHBOARD_PEERS=http://peer:18891",
	} {
		if !isStrippedLeafAgySubprocessEnv(kv) || !isStrippedSubprocessEnv(kv) {
			t.Fatalf("expected %q to be stripped from subprocess environments", kv)
		}
	}
}

func TestAuthSplit_V2326ChildLoopbackGlobalAdmitAndImageGenGating(t *testing.T) {
	am, gs, _ := setupAuthSplitTestEnv(t)
	t.Setenv("AGY_DASHBOARD_PASSWORD", "admin-only-v2326-pass")
	t.Setenv("AGY_API_KEYS", "sk-master-v2326-key")
	initConfig()

	dashOnly := gs.DashboardOnlyHandler()
	gwOnly := gs.GatewayOnlyHandler()
	childKey := am.childLoopbackKey
	if childKey == "" {
		t.Fatal("expected non-empty childLoopbackKey")
	}

	// 1. Child worker loopback credential can call /api/internal/global-admit and /api/internal/global-release
	//    even when AGY_DASHBOARD_PASSWORD is set.
	reqAdmit := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/internal/global-admit",
		strings.NewReader(`{"accountId":"acc2","priorityHint":"normal"}`))
	reqAdmit.RemoteAddr = "127.0.0.1:45123"
	reqAdmit.Header.Set("Content-Type", "application/json")
	reqAdmit.Header.Set("x-api-key", childKey)
	recAdmit := httptest.NewRecorder()
	dashOnly.ServeHTTP(recAdmit, reqAdmit)
	if recAdmit.Code != http.StatusOK {
		t.Fatalf("expected child loopback global-admit 200, got %d body=%s", recAdmit.Code, recAdmit.Body.String())
	}
	var admitResp GlobalAdmitResponse
	if err := json.Unmarshal(recAdmit.Body.Bytes(), &admitResp); err != nil || !admitResp.OK || admitResp.LeaseID == "" {
		t.Fatalf("expected valid global-admit lease, got %+v err=%v", admitResp, err)
	}

	reqRel := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/internal/global-release",
		strings.NewReader(mustJSON(GlobalReleaseRequest{LeaseID: admitResp.LeaseID})))
	reqRel.RemoteAddr = "127.0.0.1:45123"
	reqRel.Header.Set("Content-Type", "application/json")
	reqRel.Header.Set("x-api-key", childKey)
	recRel := httptest.NewRecorder()
	dashOnly.ServeHTTP(recRel, reqRel)
	if recRel.Code != http.StatusOK {
		t.Fatalf("expected child loopback global-release 200, got %d body=%s", recRel.Code, recRel.Body.String())
	}

	// 2. Child loopback credential MUST NOT grant admin access to /api/dashboard or /api/client-keys,
	//    and MUST NOT work from non-loopback RemoteAddr.
	for _, p := range []string{"/api/dashboard", "/api/client-keys"} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+p, nil)
		req.RemoteAddr = "127.0.0.1:45123"
		req.Header.Set("x-api-key", childKey)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected childLoopbackKey rejected (401) on %s, got %d", p, rec.Code)
		}
	}
	reqRemoteAdmit := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/internal/global-admit",
		strings.NewReader(`{"accountId":"acc2"}`))
	reqRemoteAdmit.RemoteAddr = "10.0.0.5:45123"
	reqRemoteAdmit.Header.Set("Content-Type", "application/json")
	reqRemoteAdmit.Header.Set("x-api-key", childKey)
	recRemoteAdmit := httptest.NewRecorder()
	dashOnly.ServeHTTP(recRemoteAdmit, reqRemoteAdmit)
	if recRemoteAdmit.Code != http.StatusUnauthorized {
		t.Fatalf("expected non-loopback childLoopbackKey rejected (401), got %d", recRemoteAdmit.Code)
	}

	// 3. Client key allowlist blocks /v1/images/generations when gemini-3.1-flash-image is excluded.
	enabled := true
	_, textOnlySecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "text-only",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-neon"},
		Enabled:       &enabled,
	})
	if err != nil {
		t.Fatalf("Create client key failed: %v", err)
	}
	reqImg := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
		strings.NewReader(`{"prompt":"sunset"}`))
	reqImg.Header.Set("Content-Type", "application/json")
	reqImg.Header.Set("x-api-key", textOnlySecret)
	recImg := httptest.NewRecorder()
	gwOnly.ServeHTTP(recImg, reqImg)
	if recImg.Code != http.StatusForbidden {
		t.Fatalf("expected text-only client key blocked (403) on /v1/images/generations, got %d body=%s", recImg.Code, recImg.Body.String())
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

type zeroReadBodySpy struct {
	reads atomic.Int32
}

func (s *zeroReadBodySpy) Read(_ []byte) (int, error) {
	s.reads.Add(1)
	return 0, errors.New("unexpected body read on path-determined route")
}

type singleReadSpyReader struct {
	data       []byte
	offset     int
	eofReached atomic.Bool
	extraReads atomic.Int32
	bytesRead  atomic.Int64
	closeCalls atomic.Int32
}

func (s *singleReadSpyReader) Read(p []byte) (int, error) {
	if s.offset >= len(s.data) {
		if s.eofReached.Swap(true) {
			s.extraReads.Add(1)
		}
		return 0, io.EOF
	}
	n := copy(p, s.data[s.offset:])
	s.offset += n
	s.bytesRead.Add(int64(n))
	return n, nil
}

func (s *singleReadSpyReader) Close() error {
	s.closeCalls.Add(1)
	return nil
}

type streamingReadCounter struct {
	r     io.Reader
	reads atomic.Int32
}

func (s *streamingReadCounter) Read(p []byte) (int, error) {
	s.reads.Add(1)
	return s.r.Read(p)
}

func TestLoopbackProbeToken_PublishAndStrictDashboardValidation(t *testing.T) {
	_, gs, tmpDir := setupAuthSplitTestEnv(t)
	dashOnly := gs.DashboardOnlyHandler()

	upgradeDir := filepath.Join(tmpDir, "upgrade-probe")
	pwSum := sha256.Sum256([]byte("digest-only-dashboard-secret-v243"))
	t.Setenv("AGY_UPGRADE_DIR", upgradeDir)
	t.Setenv("AGY_DASHBOARD_PASSWORD", "sha256:"+hex.EncodeToString(pwSum[:]))
	t.Setenv("AGY_API_KEYS", "sk-master-probe-v243")
	initConfig()

	probeFile := filepath.Join(upgradeDir, "probe.token")
	rawTok, err := os.ReadFile(probeFile)
	if err != nil {
		t.Fatalf("expected probe.token published at %s: %v", probeFile, err)
	}
	tok := strings.TrimSpace(string(rawTok))
	if tok != loopbackProbeToken || !strings.HasPrefix(tok, "agy-probe-") || len(tok) != len("agy-probe-")+48 {
		t.Fatalf("unexpected probe.token content %q (want %q)", tok, loopbackProbeToken)
	}
	if dirInfo, err := os.Lstat(upgradeDir); err != nil || dirInfo.Mode().Perm() != 0o755 {
		t.Fatalf("expected upgradeDir mode 0755, got %v (err=%v)", dirInfo.Mode().Perm(), err)
	}
	if fileInfo, err := os.Lstat(probeFile); err != nil || fileInfo.Mode().Perm() != 0o600 {
		t.Fatalf("expected probe.token mode 0600, got %v (err=%v)", fileInfo.Mode().Perm(), err)
	}

	// 1. Valid probe.token returns 200 on 127.0.0.1 and 172.18.0.1 Docker bridge for GET /api/dashboard & GET /api/upgrade under sha256: password.
	for _, remote := range []string{"127.0.0.1:41234", "172.18.0.1:41234"} {
		for _, path := range []string{"/api/dashboard?local_only=1", "/api/upgrade"} {
			req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+path, nil)
			req.RemoteAddr = remote
			req.Host = "127.0.0.1:18891"
			req.Header.Set("x-api-key", tok)
			rec := httptest.NewRecorder()
			dashOnly.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("expected 200 for probe.token from %s on %s, got %d: %s", remote, path, rec.Code, rec.Body.String())
			}
		}
	}

	// 2. Rejects proxy/browser headers, non-loopback Host, external RemoteAddr, POST, and other routes with 401.
	for _, badHdr := range []struct {
		k, v string
	}{
		{"X-Real-IP", "203.0.113.9"},
		{"X-Forwarded-For", "203.0.113.9"},
		{"X-Forwarded-Host", "dash.example.com"},
		{"X-Forwarded-Proto", "https"},
		{"Origin", "http://127.0.0.1:18891"},
		{"Sec-Fetch-Site", "same-origin"},
	} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/upgrade", nil)
		req.RemoteAddr = "127.0.0.1:41234"
		req.Host = "127.0.0.1:18891"
		req.Header.Set("x-api-key", tok)
		req.Header.Set(badHdr.k, badHdr.v)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("header %s=%q must reject probe.token with 401, got %d", badHdr.k, badHdr.v, rec.Code)
		}
	}

	for _, badHost := range []string{"dash.example.com", "172.18.0.1:18891", "evil.local:18891"} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/dashboard?local_only=1", nil)
		req.RemoteAddr = "172.18.0.1:41234"
		req.Host = badHost
		req.Header.Set("x-api-key", tok)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("Host %q must reject probe.token with 401, got %d", badHost, rec.Code)
		}
	}

	reqExtIP := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/upgrade", nil)
	reqExtIP.RemoteAddr = "198.51.100.25:41234"
	reqExtIP.Host = "127.0.0.1:18891"
	reqExtIP.Header.Set("x-api-key", tok)
	recExtIP := httptest.NewRecorder()
	dashOnly.ServeHTTP(recExtIP, reqExtIP)
	if recExtIP.Code != http.StatusUnauthorized {
		t.Fatalf("external RemoteAddr must reject probe.token with 401, got %d", recExtIP.Code)
	}

	for _, postPath := range []string{"/api/dashboard", "/api/upgrade", "/api/upgrade/approve"} {
		reqPost := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891"+postPath, strings.NewReader(`{}`))
		reqPost.RemoteAddr = "127.0.0.1:41234"
		reqPost.Host = "127.0.0.1:18891"
		reqPost.Header.Set("Content-Type", "application/json")
		reqPost.Header.Set("x-api-key", tok)
		recPost := httptest.NewRecorder()
		dashOnly.ServeHTTP(recPost, reqPost)
		if recPost.Code != http.StatusUnauthorized {
			t.Fatalf("POST %s must reject probe.token with 401, got %d", postPath, recPost.Code)
		}
	}

	for _, otherPath := range []string{"/", "/dashboard", "/api/accounts", "/api/client-keys", "/metrics", "/health"} {
		reqOther := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+otherPath, nil)
		reqOther.RemoteAddr = "127.0.0.1:41234"
		reqOther.Host = "127.0.0.1:18891"
		reqOther.Header.Set("x-api-key", tok)
		recOther := httptest.NewRecorder()
		dashOnly.ServeHTTP(recOther, reqOther)
		if recOther.Code != http.StatusUnauthorized {
			t.Fatalf("GET %s must reject probe.token with 401, got %d", otherPath, recOther.Code)
		}
	}

	// 3. Symlinked upgrade dir is refused by publishLoopbackProbeToken.
	realDir := filepath.Join(tmpDir, "real-upgrade-target")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal(err)
	}
	symUpgradeDir := filepath.Join(tmpDir, "sym-upgrade")
	if err := os.Symlink(realDir, symUpgradeDir); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGY_UPGRADE_DIR", symUpgradeDir)
	initConfig()
	if _, err := os.Lstat(filepath.Join(realDir, "probe.token")); !os.IsNotExist(err) {
		t.Fatalf("publishLoopbackProbeToken must refuse symlinked upgrade directory, err=%v", err)
	}

	// 4. Fail-closed on malformed sha256: digest or unreadable password file even with valid probe.token!
	t.Setenv("AGY_UPGRADE_DIR", upgradeDir)
	t.Setenv("AGY_DASHBOARD_PASSWORD", "sha256:malformed-hex-digest")
	initConfig()
	for _, path := range []string{"/api/dashboard?local_only=1", "/api/upgrade"} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891"+path, nil)
		req.RemoteAddr = "127.0.0.1:41234"
		req.Host = "127.0.0.1:18891"
		req.Header.Set("x-api-key", tok)
		rec := httptest.NewRecorder()
		dashOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("malformed sha256: must fail closed (401) even for probe.token on %s, got %d", path, rec.Code)
		}
	}

	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD_FILE", filepath.Join(tmpDir, "missing-dash-pw.txt"))
	initConfig()
	reqUnreadable := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/upgrade", nil)
	reqUnreadable.RemoteAddr = "127.0.0.1:41234"
	reqUnreadable.Host = "127.0.0.1:18891"
	reqUnreadable.Header.Set("x-api-key", tok)
	recUnreadable := httptest.NewRecorder()
	dashOnly.ServeHTTP(recUnreadable, reqUnreadable)
	if recUnreadable.Code != http.StatusUnauthorized {
		t.Fatalf("unreadable AGY_DASHBOARD_PASSWORD_FILE must fail closed (401) for probe.token, got %d", recUnreadable.Code)
	}
}

func TestClientKeyStore_SymlinkRefusalAndNoTempLeak(t *testing.T) {
	_, gs, tmpDir := setupAuthSplitTestEnv(t)
	gwOnly := gs.GatewayOnlyHandler()
	dashOnly := gs.DashboardOnlyHandler()

	adminPass := "symlink-guard-admin-pass"
	t.Setenv("AGY_DASHBOARD_PASSWORD", adminPass)
	t.Setenv("AGY_API_KEYS", "")
	initConfig()

	assertNoTmpFiles := func(dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", dir, err)
		}
		for _, ent := range entries {
			if strings.Contains(ent.Name(), ".tmp") {
				t.Fatalf("unexpected leftover temp file in %s: %s", dir, ent.Name())
			}
		}
	}

	// 1. Load refusal when client_keys.json is a symlink -> 401 on data plane + storeError on GET /api/client-keys + target untouched on write.
	loadDir := filepath.Join(tmpDir, "symlink-load")
	if err := os.MkdirAll(loadDir, 0o700); err != nil {
		t.Fatal(err)
	}
	targetLoad := filepath.Join(loadDir, "target.json")
	const origTargetContent = `{"sentinel":"DO_NOT_OVERWRITE"}`
	if err := os.WriteFile(targetLoad, []byte(origTargetContent), 0o600); err != nil {
		t.Fatal(err)
	}
	symLoad := filepath.Join(loadDir, "client_keys.json")
	if err := os.Symlink(targetLoad, symLoad); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGY_CLIENT_KEYS_FILE", symLoad)
	GlobalClientKeys.ResetForTest()
	initConfig()

	reqData := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqData.Host = "127.0.0.1:18890"
	recData := httptest.NewRecorder()
	gwOnly.ServeHTTP(recData, reqData)
	if recData.Code != http.StatusUnauthorized {
		t.Fatalf("expected symlinked client_keys.json to fail closed with 401 on :18890, got %d", recData.Code)
	}

	reqList := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/client-keys", nil)
	reqList.Host = "127.0.0.1:18891"
	reqList.Header.Set("x-api-key", adminPass)
	recList := httptest.NewRecorder()
	dashOnly.ServeHTTP(recList, reqList)
	if recList.Code != http.StatusOK {
		t.Fatalf("expected GET /api/client-keys 200 with storeError, got %d", recList.Code)
	}
	var listBody map[string]any
	_ = json.Unmarshal(recList.Body.Bytes(), &listBody)
	storeErr, _ := listBody["storeError"].(string)
	if !strings.Contains(storeErr, "regular non-symlink file") {
		t.Fatalf("expected storeError mentioning regular non-symlink file, got %q (%+v)", storeErr, listBody)
	}

	reqCreateSym := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/client-keys", strings.NewReader(`{"name":"sym-key"}`))
	reqCreateSym.Host = "127.0.0.1:18891"
	reqCreateSym.Header.Set("Content-Type", "application/json")
	reqCreateSym.Header.Set("x-api-key", adminPass)
	reqCreateSym.Header.Set("X-Agy-Requested-With", "dashboard")
	reqCreateSym.Header.Set("Origin", "http://127.0.0.1:18891")
	recCreateSym := httptest.NewRecorder()
	dashOnly.ServeHTTP(recCreateSym, reqCreateSym)
	if recCreateSym.Code == http.StatusOK {
		t.Fatalf("expected POST /api/client-keys on symlinked store to fail, got 200")
	}
	if afterBytes, err := os.ReadFile(targetLoad); err != nil || string(afterBytes) != origTargetContent {
		t.Fatalf("symlink target was modified! got %q err=%v", string(afterBytes), err)
	}
	assertNoTmpFiles(loadDir)

	// 2. Write refusal when symlink is planted after initial empty-store load -> target untouched & zero leftover .tmp*.
	writeDir := filepath.Join(tmpDir, "symlink-write")
	if err := os.MkdirAll(writeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	symWrite := filepath.Join(writeDir, "client_keys.json")
	t.Setenv("AGY_CLIENT_KEYS_FILE", symWrite)
	GlobalClientKeys.ResetForTest()
	initConfig()
	if GlobalClientKeys.LoadError() != nil || len(GlobalClientKeys.List()) != 0 {
		t.Fatalf("expected clean empty store before symlink plant, err=%v", GlobalClientKeys.LoadError())
	}
	targetWrite := filepath.Join(writeDir, "sensitive.txt")
	if err := os.WriteFile(targetWrite, []byte(origTargetContent), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(targetWrite, symWrite); err != nil {
		t.Fatal(err)
	}
	if _, _, err := GlobalClientKeys.Create(ClientKeyInput{Name: "post-load-sym", Scope: ClientKeyScopeGlobal}); err == nil {
		t.Fatal("expected GlobalClientKeys.Create to refuse writing through planted symlink")
	}
	if afterBytes, err := os.ReadFile(targetWrite); err != nil || string(afterBytes) != origTargetContent {
		t.Fatalf("planted symlink target was modified! got %q err=%v", string(afterBytes), err)
	}
	assertNoTmpFiles(writeDir)
}

func TestClientKeys_ZeroCopyStreamingSingleReadAndPathModelGates(t *testing.T) {
	am, gs, _ := setupAuthSplitTestEnv(t)
	gwOnly := gs.GatewayOnlyHandler()

	t.Setenv("AGY_DASHBOARD_PASSWORD", "stream-admin-pass")
	t.Setenv("AGY_API_KEYS", "")
	initConfig()

	enabled := true
	textRec, textOnlySecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "flash-only",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-3.8-flash"},
		Enabled:       &enabled,
	})
	if err != nil {
		t.Fatalf("Create textOnly key: %v", err)
	}
	_, imgAllowedSecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "flash-and-image",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-3.8-flash", imageGenServedModel},
		Enabled:       &enabled,
	})
	if err != nil {
		t.Fatalf("Create imgAllowed key: %v", err)
	}

	// 1. POST /v1/images/edits multipart disallowed client key -> 403 WITHOUT reading r.Body (0 reads!).
	editsDisallowSpy := &zeroReadBodySpy{}
	reqEdits403 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/edits", io.NopCloser(editsDisallowSpy))
	reqEdits403.Host = "127.0.0.1:18890"
	reqEdits403.Header.Set("Content-Type", "multipart/form-data; boundary=testboundary")
	reqEdits403.Header.Set("x-api-key", textOnlySecret)
	recEdits403 := httptest.NewRecorder()
	gwOnly.ServeHTTP(recEdits403, reqEdits403)
	if recEdits403.Code != http.StatusForbidden || !strings.Contains(recEdits403.Body.String(), "model_not_allowed") {
		t.Fatalf("expected 403 model_not_allowed on /v1/images/edits, got %d: %s", recEdits403.Code, recEdits403.Body.String())
	}
	if editsDisallowSpy.reads.Load() != 0 {
		t.Fatalf("expected 0 body reads on disallowed /v1/images/edits, got %d", editsDisallowSpy.reads.Load())
	}

	// 2. POST /v1beta/models/gemini-4-carbon:generateContent -> 403 even on empty or malformed JSON body (0 reads!).
	for _, tc := range []struct {
		name string
		body io.Reader
	}{
		{"empty-body", strings.NewReader("")},
		{"malformed-json", strings.NewReader("{not-valid-json")},
	} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-4-carbon:generateContent", tc.body)
		req.Host = "127.0.0.1:18890"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-goog-api-key", textOnlySecret)
		rec := httptest.NewRecorder()
		gwOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "not allowed for this API key") {
			t.Fatalf("%s: expected 403 on disallowed /v1beta/models/gemini-4-carbon:generateContent, got %d: %s", tc.name, rec.Code, rec.Body.String())
		}
	}
	gemSpy := &zeroReadBodySpy{}
	reqGemSpy := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-4-carbon:generateContent", io.NopCloser(gemSpy))
	reqGemSpy.Host = "127.0.0.1:18890"
	reqGemSpy.Header.Set("Content-Type", "application/json")
	reqGemSpy.Header.Set("x-goog-api-key", textOnlySecret)
	recGemSpy := httptest.NewRecorder()
	gwOnly.ServeHTTP(recGemSpy, reqGemSpy)
	if recGemSpy.Code != http.StatusForbidden || gemSpy.reads.Load() != 0 {
		t.Fatalf("expected 403 with 0 body reads on /v1beta/models/gemini-4-carbon:generateContent, got code=%d reads=%d", recGemSpy.Code, gemSpy.reads.Load())
	}

	reqBadGemPath := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/bad:colon:generateContent", io.NopCloser(&zeroReadBodySpy{}))
	reqBadGemPath.Host = "127.0.0.1:18890"
	reqBadGemPath.Header.Set("Content-Type", "application/json")
	reqBadGemPath.Header.Set("x-goog-api-key", textOnlySecret)
	recBadGemPath := httptest.NewRecorder()
	gwOnly.ServeHTTP(recBadGemPath, reqBadGemPath)
	if recBadGemPath.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 invalid_model_path on colon-stuffed Gemini path, got %d: %s", recBadGemPath.Code, recBadGemPath.Body.String())
	}

	// 3. POST /v1/chat/completions with model=gemini-3.1-flash-image -> 403 for text-only client key.
	reqChatImg := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions",
		strings.NewReader(`{"model":"gemini-3.1-flash-image","messages":[{"role":"user","content":"draw a mountain"}]}`))
	reqChatImg.Host = "127.0.0.1:18890"
	reqChatImg.Header.Set("Content-Type", "application/json")
	reqChatImg.Header.Set("Authorization", "Bearer "+textOnlySecret)
	recChatImg := httptest.NewRecorder()
	gwOnly.ServeHTTP(recChatImg, reqChatImg)
	if recChatImg.Code != http.StatusForbidden || !strings.Contains(recChatImg.Body.String(), "model_not_allowed") {
		t.Fatalf("expected 403 model_not_allowed on /v1/chat/completions gemini-3.1-flash-image, got %d: %s", recChatImg.Code, recChatImg.Body.String())
	}

	// 4. Single-read io.Reader spy on POST /v1/messages (multi-account routing active: len(am.accounts)==3, acct-b & acct-c disabled so primary handles turn).
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-b", Action: "disable"}); err != nil {
		t.Fatalf("disable acct-b: %v", err)
	}
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-c", Action: "disable"}); err != nil {
		t.Fatalf("disable acct-c: %v", err)
	}
	msgPayload := []byte(`{"model":"gemini-3.8-flash","max_tokens":16,"messages":[{"role":"user","content":"ping"}]}`)
	spy := &singleReadSpyReader{data: msgPayload}
	reqMsg := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", spy)
	reqMsg.Host = "127.0.0.1:18890"
	reqMsg.ContentLength = -1
	reqMsg.Header.Set("Content-Type", "application/json")
	reqMsg.Header.Set("x-api-key", textOnlySecret)
	recMsg := httptest.NewRecorder()
	gwOnly.ServeHTTP(recMsg, reqMsg)
	if recMsg.Code != http.StatusOK {
		t.Fatalf("expected 200 on POST /v1/messages with singleReadSpyReader, got %d: %s", recMsg.Code, recMsg.Body.String())
	}
	if spy.bytesRead.Load() != int64(len(msgPayload)) || spy.extraReads.Load() != 0 || spy.closeCalls.Load() != 1 {
		t.Fatalf("expected single body read (bytes=%d extraReads=0 closeCalls=1), got bytes=%d extraReads=%d closeCalls=%d",
			len(msgPayload), spy.bytesRead.Load(), spy.extraReads.Load(), spy.closeCalls.Load())
	}
	if GlobalClientKeys.LastUsed(textRec.ID).IsZero() {
		t.Fatal("expected checkAPIAuth to record lastUsed once")
	}

	// Direct check: extractRequestRoutingHintsV2 reuses preReadBodyFromContext with 0 reads on r.Body.
	preSpy := &zeroReadBodySpy{}
	reqPre := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", io.NopCloser(preSpy))
	reqPre = withPreReadBody(reqPre, msgPayload)
	hints := extractRequestRoutingHintsV2(reqPre)
	if preSpy.reads.Load() != 0 || hints.canonicalModel != "gemini-4-hydrogen" {
		t.Fatalf("expected extractRequestRoutingHintsV2 to reuse preReadBody with 0 reads, got reads=%d model=%q", preSpy.reads.Load(), hints.canonicalModel)
	}

	// 5. POST /v1/images/edits multipart streaming 200 with allowed client key (0 pre-reads in enforceClientKeyModelAllowlist!).
	allowCheckSpy := &zeroReadBodySpy{}
	reqAllowCheck := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/edits", io.NopCloser(allowCheckSpy))
	reqAllowCheck.Host = "127.0.0.1:18890"
	reqAllowCheck.Header.Set("Content-Type", "multipart/form-data; boundary=testboundary")
	reqAllowCheck.Header.Set("x-api-key", imgAllowedSecret)
	recAllowCheck := httptest.NewRecorder()
	rAfterAllow, allowOK := enforceClientKeyModelAllowlist(recAllowCheck, reqAllowCheck)
	if !allowOK || allowCheckSpy.reads.Load() != 0 {
		t.Fatalf("expected enforceClientKeyModelAllowlist ok=true with 0 reads on /v1/images/edits, got ok=%v reads=%d", allowOK, allowCheckSpy.reads.Load())
	}
	if _, hasPre := preReadBodyFromContext(rAfterAllow); hasPre {
		t.Fatal("expected /v1/images/edits to preserve streaming body without preReadBodyFromContext")
	}

	if err := am.DeleteAccount("acct-b"); err != nil {
		t.Fatalf("delete acct-b: %v", err)
	}
	if err := am.DeleteAccount("acct-c"); err != nil {
		t.Fatalf("delete acct-c: %v", err)
	}
	prim, _ := am.GetAccount("primary")
	prim.AllowedModels = []string{"*"}
	if _, err := am.UpsertAccount(prim); err != nil {
		t.Fatalf("upsert primary *: %v", err)
	}

	gsReal := NewGatewayServer()
	t.Cleanup(func() {
		gsReal.Close()
		StopImageGenEngine()
	})
	pngRaw, err := base64.StdEncoding.DecodeString(validTestPNGBase64())
	if err != nil {
		t.Fatalf("decode test PNG: %v", err)
	}
	var mpBuf bytes.Buffer
	mw := multipart.NewWriter(&mpBuf)
	_ = mw.WriteField("prompt", "soft studio lighting")
	fw, err := mw.CreateFormFile("image", "input.png")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fw.Write(pngRaw)
	_ = mw.Close()

	streamCounter := &streamingReadCounter{r: bytes.NewReader(mpBuf.Bytes())}
	reqStreamEdits := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/edits", io.NopCloser(streamCounter))
	reqStreamEdits.Host = "127.0.0.1:18890"
	reqStreamEdits.ContentLength = -1
	reqStreamEdits.Header.Set("Content-Type", mw.FormDataContentType())
	reqStreamEdits.Header.Set("x-api-key", imgAllowedSecret)
	recStreamEdits := httptest.NewRecorder()
	gsReal.GatewayOnlyHandler().ServeHTTP(recStreamEdits, reqStreamEdits)
	if recStreamEdits.Code != http.StatusOK {
		t.Fatalf("expected streaming multipart /v1/images/edits 200 with allowed client key, got %d: %s", recStreamEdits.Code, recStreamEdits.Body.String())
	}
	if streamCounter.reads.Load() == 0 {
		t.Fatal("expected MultipartReader to stream from request body")
	}
}

func TestClientKeys_ScopeEscapeHeadersSuffixesDeletedGroupAndChildLoopbackHygiene(t *testing.T) {
	am, gs, _ := setupAuthSplitTestEnv(t)
	gwOnly := gs.GatewayOnlyHandler()

	t.Setenv("AGY_DASHBOARD_PASSWORD", "scope-escape-admin-pass")
	t.Setenv("AGY_API_KEYS", "")
	initConfig()

	accB, _ := am.GetAccount("acct-b")
	accB.Groups = []string{"vip-grp"}
	if _, err := am.UpsertAccount(accB); err != nil {
		t.Fatalf("upsert acct-b: %v", err)
	}
	if _, err := am.UpsertGroup(AccountGroup{
		ID:            "vip-grp",
		Label:         "VIP Pool",
		Strategy:      RouteStrategyFillFirst,
		AllowedModels: []string{"gemini-3.8-flash"},
	}); err != nil {
		t.Fatalf("upsert vip-grp: %v", err)
	}
	if _, err := am.UpsertGroup(AccountGroup{
		ID:            "other-grp",
		Label:         "Other Pool",
		Strategy:      RouteStrategyFillFirst,
		AllowedModels: []string{"gemini-3.8-flash"},
	}); err != nil {
		t.Fatalf("upsert other-grp: %v", err)
	}

	enabled := true
	_, globalSecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:    "global-ck",
		Scope:   ClientKeyScopeGlobal,
		Enabled: &enabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, grpSecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:    "group-ck",
		Scope:   ClientKeyScopeGroup,
		ScopeID: "vip-grp",
		Enabled: &enabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, accSecret, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:    "acct-ck",
		Scope:   ClientKeyScopeAccount,
		ScopeID: "acct-b",
		Enabled: &enabled,
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. @acct: / @group: suffixes on client keys must return 401.
	for _, suffixed := range []string{
		globalSecret + "@acct:acct-b",
		globalSecret + "@acct-b",
		globalSecret + "#acct:acct-b",
		globalSecret + "@group:vip-grp",
		globalSecret + "#group:vip-grp",
		grpSecret + "@group:other-grp",
		accSecret + "@acct:primary",
	} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
		req.Host = "127.0.0.1:18890"
		req.Header.Set("Authorization", "Bearer "+suffixed)
		rec := httptest.NewRecorder()
		gwOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for suffixed client key, got %d: %s", rec.Code, rec.Body.String())
		}
	}

	// 2. Global client key with X-Agy-Account or X-Agy-Group -> 403 across GET /v1/models and POST /v1/messages.
	for _, hdr := range []struct {
		k, v string
	}{
		{"X-Agy-Account", "acct-b"},
		{"X-Agy-Account", "primary"},
		{"X-Agy-Group", "vip-grp"},
	} {
		reqGet := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
		reqGet.Host = "127.0.0.1:18890"
		reqGet.Header.Set("x-api-key", globalSecret)
		reqGet.Header.Set(hdr.k, hdr.v)
		recGet := httptest.NewRecorder()
		gwOnly.ServeHTTP(recGet, reqGet)
		if recGet.Code != http.StatusForbidden {
			t.Fatalf("global client key with %s=%s on GET /v1/models expected 403, got %d: %s", hdr.k, hdr.v, recGet.Code, recGet.Body.String())
		}

		reqPost := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
			strings.NewReader(`{"model":"gemini-3.8-flash","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
		reqPost.Host = "127.0.0.1:18890"
		reqPost.Header.Set("Content-Type", "application/json")
		reqPost.Header.Set("x-api-key", globalSecret)
		reqPost.Header.Set(hdr.k, hdr.v)
		recPost := httptest.NewRecorder()
		gwOnly.ServeHTTP(recPost, reqPost)
		if recPost.Code != http.StatusForbidden {
			t.Fatalf("global client key with %s=%s on POST /v1/messages expected 403, got %d: %s", hdr.k, hdr.v, recPost.Code, recPost.Body.String())
		}
	}

	// 3. Group client key with mismatched X-Agy-Group -> 403; after deleting group -> GET /v1/models, GET /v1beta/models, and POST /v1/messages all return 403.
	reqMismatch := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqMismatch.Host = "127.0.0.1:18890"
	reqMismatch.Header.Set("x-api-key", grpSecret)
	reqMismatch.Header.Set("X-Agy-Group", "other-grp")
	recMismatch := httptest.NewRecorder()
	gwOnly.ServeHTTP(recMismatch, reqMismatch)
	if recMismatch.Code != http.StatusForbidden {
		t.Fatalf("mismatched X-Agy-Group on group client key expected 403, got %d: %s", recMismatch.Code, recMismatch.Body.String())
	}

	if err := am.DeleteGroup("vip-grp"); err != nil {
		t.Fatalf("DeleteGroup(vip-grp): %v", err)
	}
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v1/models", ""},
		{http.MethodGet, "/v1beta/models", ""},
		{http.MethodPost, "/v1/messages", `{"model":"gemini-3.8-flash","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`},
	} {
		var bodyRdr io.Reader
		if tc.body != "" {
			bodyRdr = strings.NewReader(tc.body)
		}
		req := httptest.NewRequest(tc.method, "http://127.0.0.1:18890"+tc.path, bodyRdr)
		req.Host = "127.0.0.1:18890"
		if tc.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("x-api-key", grpSecret)
		rec := httptest.NewRecorder()
		gwOnly.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("deleted group client key on %s %s expected 403, got %d: %s", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	// 4. Unconditional caller auth header stripping before forwarding to child worker (even when childLoopbackKey and apiKeys are empty).
	var seenHeaders atomic.Value
	mountMockChildWorker(t, am, "acct-b", func(w http.ResponseWriter, r *http.Request) {
		seenHeaders.Store(r.Header.Get("Authorization") + "|" + r.Header.Get("x-goog-api-key") + "|" + r.Header.Get("x-api-key"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}`))
	})
	origChildKey := am.childLoopbackKey
	am.childLoopbackKey = ""
	t.Cleanup(func() { am.childLoopbackKey = origChildKey })

	reqChild := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-3.8-flash","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
	reqChild.Host = "127.0.0.1:18890"
	reqChild.Header.Set("Content-Type", "application/json")
	reqChild.Header.Set("Authorization", "Bearer "+accSecret)
	reqChild.Header.Set("x-goog-api-key", accSecret)
	reqChild.Header.Set("x-api-key", accSecret)
	recChild := httptest.NewRecorder()
	gwOnly.ServeHTTP(recChild, reqChild)
	if recChild.Code != http.StatusOK {
		t.Fatalf("expected 200 routed to mock child worker, got %d: %s", recChild.Code, recChild.Body.String())
	}
	if got, _ := seenHeaders.Load().(string); got != "||" {
		t.Fatalf("expected caller Authorization, x-goog-api-key, and x-api-key unconditionally stripped, got %q", got)
	}
}
