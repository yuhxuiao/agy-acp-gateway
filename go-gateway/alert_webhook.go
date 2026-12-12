package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	alertWebhookTimeout   = 5 * time.Second
	alertWebhookDedupTTL  = 60 * time.Second
	alertWebhookMaxFlight = 8
)

var (
	alertEmailRedactRe = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	alertTokenRedactRe = regexp.MustCompile(`(?i)\b(ya29\.[A-Za-z0-9._\-]+|1//[A-Za-z0-9._\-]+|agy-ck-[A-Za-z0-9._\-]+|(?:bearer\s+)[A-Za-z0-9._\-]+)`)
	alertKVSecretRe    = regexp.MustCompile(`(?i)\b(token|access_token|refresh_token|api_key|apikey|secret|password)\s*([:=])\s*([^\s"'&,;]+)`)
	alertWebhookClient = &http.Client{Timeout: alertWebhookTimeout}
	alertWebhookSem    = make(chan struct{}, alertWebhookMaxFlight)
	alertDedupMu       sync.Mutex
	alertDedupLast     = make(map[string]time.Time)
)

func resetAlertWebhookDedupForTest() {
	alertDedupMu.Lock()
	alertDedupLast = make(map[string]time.Time)
	alertDedupMu.Unlock()
}

func redactAlertText(s string) string {
	clean := gwcfg.RedactSecretsInString(strings.TrimSpace(s))
	if clean == "" {
		return ""
	}
	clean = alertEmailRedactRe.ReplaceAllString(clean, "[redacted-email]")
	clean = alertKVSecretRe.ReplaceAllString(clean, "${1}${2}[redacted]")
	clean = alertTokenRedactRe.ReplaceAllString(clean, "[redacted-token]")
	return truncateRunes(clean, 400)
}

func isFeishuOrLarkWebhookURL(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "open.feishu.cn" || strings.HasSuffix(host, ".feishu.cn") ||
		host == "open.larksuite.com" || strings.HasSuffix(host, ".larksuite.com")
}

func buildAlertWebhookPayload(u *url.URL, event, accountID, reason, verifyURL string, now time.Time) ([]byte, error) {
	ts := now.UTC().Format(time.RFC3339)
	cleanEvent := strings.TrimSpace(event)
	cleanAcc := strings.TrimSpace(accountID)
	cleanReason := redactAlertText(reason)
	cleanURL := extractVerificationURL(verifyURL)
	if cleanURL == "" && strings.TrimSpace(verifyURL) != "" {
		cleanURL = redactAlertText(verifyURL)
	}

	if isFeishuOrLarkWebhookURL(u) {
		var sb strings.Builder
		fmt.Fprintf(&sb, "[agy-acp-gateway] event=%s", cleanEvent)
		if cleanAcc != "" {
			fmt.Fprintf(&sb, "\naccount: %s", cleanAcc)
		}
		if cleanReason != "" {
			fmt.Fprintf(&sb, "\nreason: %s", cleanReason)
		}
		if cleanURL != "" {
			fmt.Fprintf(&sb, "\nverify_url: %s", cleanURL)
		}
		fmt.Fprintf(&sb, "\ntime: %s", ts)
		return json.Marshal(map[string]any{
			"msg_type": "text",
			"content": map[string]string{
				"text": sb.String(),
			},
		})
	}

	body := map[string]any{
		"event":     cleanEvent,
		"accountId": cleanAcc,
		"reason":    cleanReason,
		"timestamp": ts,
	}
	if cleanURL != "" {
		body["verifyUrl"] = cleanURL
	}
	return json.Marshal(body)
}

// sendSecurityAlertWebhook asynchronously notifies an operator-configured webhook on
// tos_tripped, verification_required, or pool_halted events (5s timeout, non-blocking, redacted).
func sendSecurityAlertWebhook(event, accountID, reason, verifyURL string) {
	rawURL := strings.TrimSpace(gwcfg.Current().AlertWebhookURL)
	if rawURL == "" {
		return
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || strings.TrimSpace(parsed.Host) == "" {
		return
	}
	now := time.Now()
	dedupKey := strings.ToLower(strings.TrimSpace(event)) + "|" + strings.ToLower(strings.TrimSpace(accountID))
	alertDedupMu.Lock()
	if last, ok := alertDedupLast[dedupKey]; ok && now.Sub(last) < alertWebhookDedupTTL {
		alertDedupMu.Unlock()
		return
	}
	alertDedupLast[dedupKey] = now
	if len(alertDedupLast) > 256 {
		for k, ts := range alertDedupLast {
			if now.Sub(ts) >= alertWebhookDedupTTL {
				delete(alertDedupLast, k)
			}
		}
	}
	alertDedupMu.Unlock()

	payload, err := buildAlertWebhookPayload(parsed, event, accountID, reason, verifyURL, now)
	if err != nil {
		return
	}
	select {
	case alertWebhookSem <- struct{}{}:
	default:
		return
	}
	go func(targetURL string, body []byte) {
		defer func() { <-alertWebhookSem }()
		ctx, cancel := context.WithTimeout(context.Background(), alertWebhookTimeout)
		defer cancel()
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
		if reqErr != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, respErr := alertWebhookClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		_ = respErr
	}(rawURL, payload)
}
