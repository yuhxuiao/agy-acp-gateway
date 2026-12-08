package cleanroom

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestPersistRuleFile_ConcurrentFlockZeroLoss(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "waf_rewrite_rules.json")

	const numRules = 24
	const dupWriters = 4

	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, numRules+dupWriters)

	for i := 0; i < numRules; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			lit := fmt.Sprintf("concurrent-waf-rule-literal-%03d-trigger", i)
			if err := PersistRuleFile(target, lit, "system", nil); err != nil {
				errCh <- fmt.Errorf("rule %d: %w", i, err)
			}
		}()
	}
	// Also race duplicate writers for rule 0 to verify deduplication under flock.
	for j := 0; j < dupWriters; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			lit := fmt.Sprintf("concurrent-waf-rule-literal-%03d-trigger", 0)
			if err := PersistRuleFile(target, lit, "system", nil); err != nil {
				errCh <- fmt.Errorf("dup rule 0: %w", err)
			}
		}()
	}

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("PersistRuleFile failed under concurrency: %v", err)
	}

	st, err := os.Stat(target)
	if err != nil {
		t.Fatalf("stat %s: %v", target, err)
	}
	if perm := st.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected 0600 permissions on %s, got %04o", target, perm)
	}

	raw, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read %s: %v", target, err)
	}
	rules, err := ParseRuleFile(raw)
	if err != nil {
		t.Fatalf("ParseRuleFile: %v", err)
	}
	if len(rules) != numRules {
		t.Fatalf("expected exactly %d unique rules persisted with zero loss, got %d", numRules, len(rules))
	}
	seen := make(map[string]bool, len(rules))
	for _, r := range rules {
		if seen[r.Literal] {
			t.Fatalf("duplicate rule literal persisted: %q", r.Literal)
		}
		seen[r.Literal] = true
	}
	for i := 0; i < numRules; i++ {
		lit := fmt.Sprintf("concurrent-waf-rule-literal-%03d-trigger", i)
		if !seen[lit] {
			t.Fatalf("missing concurrently persisted rule %q", lit)
		}
	}
}
