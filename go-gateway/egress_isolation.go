package main

import (
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"sort"
	"strings"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

// AccountEgressObservation caches non-secret egress metadata observed by ProbeAccountEgressContext.
// Raw public IPs are hashed immediately (16-hex SHA-256) and never stored in plaintext.
type AccountEgressObservation struct {
	IPHash   string    `json:"egressIpHash,omitempty"`
	MaskedIP string    `json:"egressMaskedIp,omitempty"`
	Country  string    `json:"egressCountry,omitempty"`
	City     string    `json:"egressCity,omitempty"`
	ProbedAt time.Time `json:"egressProbedAt,omitempty"`
}

func hashEgressIP(rawIP string) string {
	ip := strings.TrimSpace(rawIP)
	if ip == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("agy-egress-v1:" + ip))
	return hex.EncodeToString(sum[:8])
}

func hintHasAnyToken(lowHint string, targets ...string) bool {
	if lowHint == "" {
		return false
	}
	toks := strings.FieldsFunc(lowHint, func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
	})
	for _, tok := range toks {
		for _, want := range targets {
			if tok == want {
				return true
			}
		}
	}
	return false
}

// countryToTimezoneAndLocale maps ISO-3166 alpha-2 country/region codes to a realistic IANA TZ
// and UTF-8 LANG so per-account agy subprocesses never advertise host-wide Asia/Shanghai behind
// US/JP/SG/EU residential or datacenter proxies.
func countryToTimezoneAndLocale(country, hint string) (tz, lang string) {
	c := strings.ToUpper(strings.TrimSpace(country))
	lowHint := strings.ToLower(strings.TrimSpace(hint))
	switch c {
	case "US", "USA":
		if strings.Contains(lowHint, "new york") ||
			hintHasAnyToken(lowHint, "east", "ny", "nyc", "va", "iad", "ewr", "miami", "ashburn", "virginia", "boston", "atlanta") {
			return "America/New_York", "en_US.UTF-8"
		}
		if hintHasAnyToken(lowHint, "central", "dallas", "chicago", "ord", "dfw", "houston", "texas") {
			return "America/Chicago", "en_US.UTF-8"
		}
		return "America/Los_Angeles", "en_US.UTF-8"
	case "JP", "JPN":
		return "Asia/Tokyo", "en_US.UTF-8"
	case "SG", "SGP":
		return "Asia/Singapore", "en_US.UTF-8"
	case "TW", "TWN":
		return "Asia/Taipei", "en_US.UTF-8"
	case "HK", "HKG":
		return "Asia/Hong_Kong", "en_US.UTF-8"
	case "KR", "KOR":
		return "Asia/Seoul", "en_US.UTF-8"
	case "GB", "UK", "GBR":
		return "Europe/London", "en_US.UTF-8"
	case "DE", "DEU":
		return "Europe/Berlin", "en_US.UTF-8"
	case "NL", "NLD":
		return "Europe/Amsterdam", "en_US.UTF-8"
	case "FR", "FRA":
		return "Europe/Paris", "en_US.UTF-8"
	case "CH", "CHE":
		return "Europe/Zurich", "en_US.UTF-8"
	case "CA", "CAN":
		if hintHasAnyToken(lowHint, "vancouver", "west", "yvr") {
			return "America/Vancouver", "en_US.UTF-8"
		}
		return "America/Toronto", "en_US.UTF-8"
	case "AU", "AUS":
		return "Australia/Sydney", "en_US.UTF-8"
	case "IN", "IND":
		return "Asia/Kolkata", "en_US.UTF-8"
	case "EU":
		return "Europe/Amsterdam", "en_US.UTF-8"
	default:
		return "", ""
	}
}

func inferCountryFromProxyPreset(presetID string) (country, hint string) {
	p := strings.ToLower(strings.TrimSpace(presetID))
	if p == "" || p == "direct" || p == "custom" {
		return "", ""
	}
	for _, opt := range LoadProxyPresets() {
		if strings.EqualFold(opt.ID, p) {
			reg := strings.ToUpper(strings.TrimSpace(opt.Region))
			if reg != "" && reg != "DIRECT" && reg != "CUSTOM" {
				return reg, p + " " + opt.Label
			}
			break
		}
	}
	tokens := strings.FieldsFunc(p, func(r rune) bool {
		return r == '-' || r == '_' || r == '.' || r == '/'
	})
	for _, tok := range tokens {
		switch tok {
		case "us", "usa":
			return "US", p
		case "jp", "jpn", "tokyo", "osaka":
			return "JP", p
		case "sg", "sgp", "singapore":
			return "SG", p
		case "tw", "twn", "taipei", "taiwan":
			return "TW", p
		case "hk", "hkg", "hongkong":
			return "HK", p
		case "kr", "kor", "seoul":
			return "KR", p
		case "uk", "gb", "london":
			return "GB", p
		case "de", "frankfurt", "berlin":
			return "DE", p
		case "nl", "amsterdam":
			return "NL", p
		case "fr", "paris":
			return "FR", p
		case "ch", "zurich":
			return "CH", p
		case "ca", "toronto", "vancouver":
			return "CA", p
		case "au", "sydney":
			return "AU", p
		case "in", "mumbai", "india":
			return "IN", p
		case "eu", "europe":
			return "EU", p
		}
	}
	return "", ""
}

// ResolveAccountLocaleEnv returns the per-account TZ and LANG matching the account's explicit
// setting, verified egress country, or configured proxy preset region.
// For direct accounts without explicit/verified locale, tz is empty (preserves host TZ).
func ResolveAccountLocaleEnv(acc AccountProfile, resolvedProxy, probedCountry, probedCity string) (tz, lang string) {
	if t := strings.TrimSpace(acc.Timezone); t != "" && !strings.ContainsAny(t, "\r\n\x00") {
		tz = t
	}
	if l := strings.TrimSpace(acc.Locale); l != "" && !strings.ContainsAny(l, "\r\n\x00") {
		lang = l
	}
	if tz != "" && lang != "" {
		return tz, lang
	}
	country := strings.TrimSpace(probedCountry)
	hint := strings.TrimSpace(probedCity)
	if country == "" {
		country = strings.TrimSpace(acc.EgressCountry)
		if hint == "" {
			hint = strings.TrimSpace(acc.EgressCity)
		}
	}
	if country == "" {
		c2, h2 := inferCountryFromProxyPreset(acc.ProxyPreset)
		country, hint = c2, h2
	}
	if country != "" {
		inferredTZ, inferredLang := countryToTimezoneAndLocale(country, hint+" "+acc.ProxyPreset)
		if tz == "" {
			tz = inferredTZ
		}
		if lang == "" {
			lang = inferredLang
		}
	}
	if tz == "" && strings.TrimSpace(resolvedProxy) != "" {
		// Overseas/proxied account with unknown region: avoid leaking host TZ (e.g. Asia/Shanghai).
		tz = "UTC"
	}
	if lang == "" {
		lang = "en_US.UTF-8"
	}
	return tz, lang
}

// applyAccountLocaleEnv sets TZ (when non-empty) and LANG cleanly without duplicating keys.
func applyAccountLocaleEnv(env []string, tz, lang string) []string {
	tz = strings.TrimSpace(tz)
	lang = strings.TrimSpace(lang)
	if tz == "" && lang == "" {
		return env
	}
	out := make([]string, 0, len(env)+2)
	for _, kv := range env {
		if tz != "" && strings.HasPrefix(kv, "TZ=") {
			continue
		}
		if lang != "" && (strings.HasPrefix(kv, "LANG=") || strings.HasPrefix(kv, "LC_ALL=")) {
			continue
		}
		out = append(out, kv)
	}
	if tz != "" {
		out = append(out, "TZ="+tz)
	}
	if lang != "" {
		out = append(out, "LANG="+lang)
	}
	return out
}

func resolvePrimaryAccountLocaleEnv(resolvedProxy string) (tz, lang string) {
	if isChildAccountWorker() {
		return "", ""
	}
	if GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
			obs := GlobalAccountManager.GetAccountEgressObservation(prim.ID)
			return ResolveAccountLocaleEnv(prim, resolvedProxy, obs.Country, obs.City)
		}
	}
	if strings.TrimSpace(resolvedProxy) != "" {
		return "UTC", "en_US.UTF-8"
	}
	return "", "en_US.UTF-8"
}

// RecordAccountEgressObservation records the hashed public exit IP and geo metadata for an account
// (in memory and persisted non-secret AccountProfile fields) without storing raw IPs.
func (am *AccountManager) RecordAccountEgressObservation(accountID, rawIP, maskedIP, country, city string) AccountEgressObservation {
	if am == nil {
		return AccountEgressObservation{}
	}
	id := strings.ToLower(strings.TrimSpace(accountID))
	if id == "" {
		return AccountEgressObservation{}
	}
	obs := AccountEgressObservation{
		IPHash:   hashEgressIP(rawIP),
		MaskedIP: strings.TrimSpace(maskedIP),
		Country:  strings.ToUpper(strings.TrimSpace(country)),
		City:     strings.TrimSpace(city),
		ProbedAt: time.Now().UTC(),
	}
	am.egressMu.Lock()
	if am.egressObs == nil {
		am.egressObs = make(map[string]AccountEgressObservation)
	}
	am.egressObs[id] = obs
	am.egressMu.Unlock()

	// Persist non-secret egress metadata onto AccountProfile so IP dedup and TZ alignment survive restarts.
	am.mu.Lock()
	changed := false
	for i := range am.accounts {
		if am.accounts[i].ID == id {
			if obs.IPHash != "" && am.accounts[i].EgressIPHash != obs.IPHash {
				am.accounts[i].EgressIPHash = obs.IPHash
				changed = true
			}
			if obs.MaskedIP != "" && am.accounts[i].EgressMaskedIP != obs.MaskedIP {
				am.accounts[i].EgressMaskedIP = obs.MaskedIP
				changed = true
			}
			if obs.Country != "" && am.accounts[i].EgressCountry != obs.Country {
				am.accounts[i].EgressCountry = obs.Country
				changed = true
			}
			if obs.City != "" && am.accounts[i].EgressCity != obs.City {
				am.accounts[i].EgressCity = obs.City
				changed = true
			}
			break
		}
	}
	if changed && am.filePath != "" {
		_ = am.saveToDiskLocked()
	}
	am.mu.Unlock()
	return obs
}

func (am *AccountManager) GetAccountEgressObservation(accountID string) AccountEgressObservation {
	if am == nil {
		return AccountEgressObservation{}
	}
	id := strings.ToLower(strings.TrimSpace(accountID))
	am.egressMu.RLock()
	obs := am.egressObs[id]
	am.egressMu.RUnlock()
	if obs.IPHash == "" || obs.Country == "" {
		if acc, ok := am.GetAccount(id); ok {
			if obs.IPHash == "" {
				obs.IPHash = strings.TrimSpace(acc.EgressIPHash)
			}
			if obs.MaskedIP == "" {
				obs.MaskedIP = strings.TrimSpace(acc.EgressMaskedIP)
			}
			if obs.Country == "" {
				obs.Country = strings.TrimSpace(acc.EgressCountry)
			}
			if obs.City == "" {
				obs.City = strings.TrimSpace(acc.EgressCity)
			}
		}
	}
	return obs
}

func accountVerifiedEgressKey(acc AccountProfile, obs AccountEgressObservation) string {
	if h := strings.TrimSpace(obs.IPHash); h != "" {
		return "ip:" + h
	}
	if h := strings.TrimSpace(acc.EgressIPHash); h != "" {
		return "ip:" + h
	}
	return ""
}

func accountAdvisoryEgressKey(acc AccountProfile, obs AccountEgressObservation) string {
	if k := accountVerifiedEgressKey(acc, obs); k != "" {
		return k
	}
	p := strings.ToLower(strings.TrimSpace(acc.ProxyPreset))
	if p == "" || p == "direct" {
		return "direct"
	}
	if p == "custom" {
		if u, err := url.Parse(strings.TrimSpace(acc.CustomProxy)); err == nil && u.Host != "" {
			user := ""
			if u.User != nil {
				user = u.User.Username()
			}
			return "custom:" + strings.ToLower(u.Scheme) + "://" + user + "@" + strings.ToLower(u.Host)
		}
	}
	return ""
}

func sortAccountsByDedupWinnerOrder(list []AccountProfile) {
	sort.Slice(list, func(i, j int) bool {
		pi, pj := list[i].EffectivePriority(), list[j].EffectivePriority()
		if pi != pj {
			return pi < pj
		}
		if list[i].Primary != list[j].Primary {
			return list[i].Primary
		}
		return list[i].ID < list[j].ID
	})
}

// ComputeVerifiedEgressBlockedMap inspects enabled accounts sharing an identical verified egress IP
// hash and returns a map of duplicate accountID -> winning owner accountID that should be held back
// from simultaneous automatic pool scheduling when AGY_EGRESS_IP_DEDUP_GUARD=true.
func (am *AccountManager) ComputeVerifiedEgressBlockedMap(accounts []AccountProfile) map[string]string {
	if am == nil || !gwcfg.Current().EgressIPDedupGuard || len(accounts) < 2 {
		return nil
	}
	am.egressMu.RLock()
	obsCopy := make(map[string]AccountEgressObservation, len(am.egressObs))
	for k, v := range am.egressObs {
		obsCopy[k] = v
	}
	am.egressMu.RUnlock()

	byKey := make(map[string][]AccountProfile)
	for _, a := range accounts {
		if !a.Enabled || a.EffectiveSchedState() != SchedStateActive {
			continue
		}
		k := accountVerifiedEgressKey(a, obsCopy[a.ID])
		if k == "" {
			continue
		}
		byKey[k] = append(byKey[k], a)
	}
	var blocked map[string]string
	for _, group := range byKey {
		if len(group) < 2 {
			continue
		}
		sortAccountsByDedupWinnerOrder(group)
		winner := group[0].ID
		for _, dup := range group[1:] {
			if blocked == nil {
				blocked = make(map[string]string)
			}
			blocked[dup.ID] = winner
		}
	}
	return blocked
}

// ComputeEgressConflictPeers returns per-account lists of other enabled accounts sharing either the
// same verified exit IP hash or the same deterministic egress target (e.g. both "direct" or identical
// custom proxy host+user) for Dashboard visibility and ProbeAccountEgress warnings.
func (am *AccountManager) ComputeEgressConflictPeers(accounts []AccountProfile) map[string][]string {
	if am == nil || len(accounts) < 2 {
		return nil
	}
	am.egressMu.RLock()
	obsCopy := make(map[string]AccountEgressObservation, len(am.egressObs))
	for k, v := range am.egressObs {
		obsCopy[k] = v
	}
	am.egressMu.RUnlock()

	byKey := make(map[string][]string)
	for _, a := range accounts {
		if !a.Enabled || a.EffectiveSchedState() != SchedStateActive {
			continue
		}
		k := accountAdvisoryEgressKey(a, obsCopy[a.ID])
		if k == "" {
			continue
		}
		byKey[k] = append(byKey[k], a.ID)
	}
	out := make(map[string][]string)
	for _, ids := range byKey {
		if len(ids) < 2 {
			continue
		}
		sort.Strings(ids)
		for _, id := range ids {
			peers := make([]string, 0, len(ids)-1)
			for _, other := range ids {
				if other != id {
					peers = append(peers, other)
				}
			}
			out[id] = peers
		}
	}
	return out
}
