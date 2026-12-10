package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func waitForActiveWaiters(t *testing.T, s *AcpProjectSession, entry *ParkedMcpCall, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		got := entry.ActiveWaiters
		s.mu.Unlock()
		if got == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	s.mu.Lock()
	got := entry.ActiveWaiters
	s.mu.Unlock()
	t.Fatalf("timed out waiting for ActiveWaiters=%d on %s, got %d", want, entry.Call.ID, got)
}

func resolveInterruptTurnAsync(s *AcpProjectSession, text string) {
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			s.mu.Lock()
			cur := s.activeTurn
			s.mu.Unlock()
			if cur != nil {
				cur.mu.Lock()
				already := cur.resolved
				if !already {
					cur.resolved = true
				}
				cur.mu.Unlock()
				if !already {
					cur.closeDelta()
					cur.resolveChan <- TurnResult{
						StopReason: "end_turn",
						Text:       text,
					}
					return
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
}

func TestV254InterruptWaiter_PrefersActiveParkedOverZeroWaiterRelayed(t *testing.T) {
	t.Run("sequential_2tool_batch_relayed_call1_active_call2", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		t.Setenv("AGY_TOOL_RELAY_MS", "35")
		t.Setenv("AGY_MAX_TOOL_RELAYS", "5")
		initConfig()

		sess := NewAcpProjectSession("sid:v254-waiter-e2e:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009954"
		sess.SessionID = sid
		sess.ModelID = "gemini-4-neon"
		sess.ThoughtLevel = "xhigh"
		sess.MessageCount = 4
		sess.lastTurnAssistant = true
		sess.HistoryFingerprint = computeFirstUserFingerprint([]map[string]any{
			{"role": "user", "content": "hello"},
			{"role": "assistant", "content": "hi"},
			{"role": "user", "content": "inspect two files"},
		})
		readMcp := mcpToolName("Read")
		bashMcp := mcpToolName("Bash")
		sess.DeclaredMcpTools = map[string]bool{"Read": true, "Bash": true}
		sess.McpToHostMap = map[string]string{readMcp: "Read", bashMcp: "Bash"}
		sess.ToolsCatalog = []ToolDef{
			{Name: "Read", McpName: readMcp},
			{Name: "Bash", McpName: bashMcp},
		}
		sess.ToolFingerprint = toolCatalogFingerprint(sess.ToolsCatalog)

		dbPath := filepath.Join(ConversationsDir(), sid+".db")
		writeTestPlannerStepSQLite(t, dbPath, 1, buildTestPlannerStepPayload([][3]string{
			{"call_1", readMcp, `{"file_path":"/a.txt"}`},
			{"call_2", bashMcp, `{"command":"sleep 10"}`},
		}))

		turn1 := newActiveTurnState(nil, func() {})
		sess.mu.Lock()
		sess.PromptInFlight = true
		sess.activeTurn = turn1
		sess.mu.Unlock()

		call1Relayed := make(chan map[string]any, 1)
		call2Result := make(chan map[string]any, 1)
		go func() {
			// Step 1: agy invokes Call1, which parks Call1 + pre-dispatches Call2, then Call1 relays on timer.
			r1Relay := sess.executeMcpToolCall(context.Background(), "Read", map[string]any{"file_path": "/a.txt"})
			call1Relayed <- r1Relay

			// Step 2: agy sequentially invokes Call2, which pops PendingSiblingCalls and actively blocks.
			r2 := sess.executeMcpToolCall(context.Background(), "Bash", map[string]any{"command": "sleep 10"})
			call2Result <- r2

			// Step 3: Upstream LLM finishes the interrupted/compacted turn.
			sess.mu.Lock()
			sess.PromptInFlight = false
			cur := sess.activeTurn
			sess.activeTurn = nil
			sess.mu.Unlock()
			if cur != nil {
				cur.mu.Lock()
				already := cur.resolved
				cur.resolved = true
				cur.mu.Unlock()
				if !already {
					cur.closeDelta()
					cur.resolveChan <- TurnResult{
						StopReason: "end_turn",
						Text:       "INTERRUPT_DELIVERED_TO_ACTIVE_CALL2_OK",
					}
				}
			}
		}()

		var res1 TurnResult
		select {
		case res1 = <-turn1.resolveChan:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for batched 2-tool turn 1")
		}
		if res1.StopReason != "tool_use" || len(res1.ToolCalls) != 2 {
			t.Fatalf("expected 2 batched tool calls, got %+v", res1)
		}
		call1ID := res1.ToolCalls[0].ID
		call2ID := res1.ToolCalls[1].ID

		// Wait until Call1 has relayed (ActiveWaiters == 0, in RelayedCalls).
		select {
		case relayMsg := <-call1Relayed:
			if !strings.Contains(fmt.Sprint(relayMsg["content"]), AwaitToolName) {
				t.Fatalf("expected Call1 relay instruction, got %+v", relayMsg)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Call1 to relay")
		}

		// Wait until Call2 is actively blocked in awaitParkedEntry (ActiveWaiters == 1).
		sess.mu.Lock()
		call1Entry := sess.RelayedCalls[call1ID]
		call2Entry := sess.ParkedCalls[call2ID]
		sess.mu.Unlock()
		if call1Entry == nil || call2Entry == nil {
			t.Fatalf("expected call1 in RelayedCalls (%v) and call2 in ParkedCalls (%v)", call1Entry != nil, call2Entry != nil)
		}
		waitForActiveWaiters(t, sess, call1Entry, 0)
		waitForActiveWaiters(t, sess, call2Entry, 1)

		// Now host user interrupts with a compaction prompt while Call1 has 0 waiters and Call2 has 1 waiter.
		msgsComp := []map[string]any{
			{"role": "user", "content": "hello"},
			{"role": "assistant", "content": "hi"},
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "tool_result", "tool_use_id": "prev_consumed_id", "content": "old tool output"},
					map[string]any{"type": "text", "text": "Your task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests and your previous actions."},
				},
			},
		}

		res2, err2 := sess.RunTurn(context.Background(), msgsComp, sess.ToolsCatalog, "xhigh", nil, nil)
		if err2 != nil {
			t.Fatalf("RunTurn interrupt failed: %v", err2)
		}
		if res2.StopReason != "end_turn" || !strings.Contains(res2.Text, "INTERRUPT_DELIVERED_TO_ACTIVE_CALL2_OK") {
			t.Fatalf("unexpected RunTurn result: %+v", res2)
		}

		gotCall2 := <-call2Result
		if !strings.Contains(fmt.Sprint(gotCall2["content"]), "detailed summary of the conversation") {
			t.Fatalf("expected active Call2 to receive full user interrupt payload, got: %+v", gotCall2)
		}

		// Call1 (0-waiter relayed) must receive the drained/stub interrupt message.
		select {
		case gotCall1 := <-call1Entry.ResultChan:
			if isErr, _ := gotCall1["isError"].(bool); !isErr {
				t.Fatalf("expected Call1 stub isError=true, got %+v", gotCall1)
			}
			if !strings.Contains(fmt.Sprint(gotCall1["content"]), "Host user interrupted the pending tool execution; follow the updated instruction delivered in this batch.") {
				t.Fatalf("expected Call1 to receive drained stub message, got: %+v", gotCall1)
			}
			if strings.Contains(fmt.Sprint(gotCall1["content"]), "detailed summary of the conversation") {
				t.Fatalf("Call1 must NOT receive the full interrupt payload when Call2 is actively waiting: %+v", gotCall1)
			}
		case <-time.After(time.Second):
			t.Fatal("expected drained stub payload on Call1.ResultChan")
		}

		waitForActiveWaiters(t, sess, call1Entry, 0)
		waitForActiveWaiters(t, sess, call2Entry, 0)
	})

	t.Run("relayed_only_call1_zero_waiters_vs_parked_call2_active_waiter", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		sess := NewAcpProjectSession("sid:v254-waiter-relayed-only:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009955"
		sess.SessionID = sid
		sess.PromptInFlight = true

		call1 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call1", Name: "Read"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			ActiveWaiters: 0,
		}
		call2 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call2", Name: "Bash"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			ActiveWaiters: 1,
		}
		// Put Call1 ONLY in RelayedCalls and AFTER Call2 in LastDeliveredCallIDs to ensure ActiveWaiters wins regardless of order.
		sess.RelayedCalls = map[string]*ParkedMcpCall{"acp_call1": call1}
		sess.ParkedCalls = map[string]*ParkedMcpCall{"acp_call2": call2}
		sess.LastDeliveredCallIDs = []string{"acp_call2", "acp_call1"}

		resolveInterruptTurnAsync(sess, "OK_RELAYED_ONLY")
		var fd atomic.Int64
		abortBlocks := []map[string]any{{"type": "text", "text": "FULL_USER_INTERRUPT_PAYLOAD_V254"}}
		res, err := sess.resumeParkedTurnInternal(context.Background(), nil, nil, nil, time.Now(), &fd, abortBlocks, nil)
		if err != nil {
			t.Fatalf("resumeParkedTurnInternal failed: %v", err)
		}
		if res.Text != "OK_RELAYED_ONLY" {
			t.Fatalf("unexpected turn result text: %q", res.Text)
		}

		got2 := <-call2.ResultChan
		if !strings.Contains(fmt.Sprint(got2["content"]), "FULL_USER_INTERRUPT_PAYLOAD_V254") {
			t.Fatalf("expected Call2 (ActiveWaiters=1) to get full interrupt payload, got %+v", got2)
		}
		got1 := <-call1.ResultChan
		if !strings.Contains(fmt.Sprint(got1["content"]), "Host user interrupted the pending tool execution; follow the updated instruction delivered in this batch.") {
			t.Fatalf("expected Call1 (RelayedCalls, ActiveWaiters=0) to get drained stub, got %+v", got1)
		}
	})
}

func TestV254InterruptWaiter_AllZeroWaitersPreservesFallbackOrder(t *testing.T) {
	t.Run("relayed_beats_non_relayed_when_all_waiters_zero", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		sess := NewAcpProjectSession("sid:v254-fallback-1:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009961"
		sess.SessionID = sid
		sess.PromptInFlight = true

		call1 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call1", Name: "Read"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			ActiveWaiters: 0,
		}
		call2 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call2", Name: "Bash"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			ActiveWaiters: 0,
		}
		sess.ParkedCalls = map[string]*ParkedMcpCall{"acp_call1": call1, "acp_call2": call2}
		sess.RelayedCalls = map[string]*ParkedMcpCall{"acp_call1": call1}
		sess.LastDeliveredCallIDs = []string{"acp_call1", "acp_call2"}

		resolveInterruptTurnAsync(sess, "FALLBACK_RELAYED_OK")
		var fd atomic.Int64
		abortBlocks := []map[string]any{{"type": "text", "text": "INTERRUPT_PAYLOAD_FALLBACK_1"}}
		if _, err := sess.resumeParkedTurnInternal(context.Background(), nil, nil, nil, time.Now(), &fd, abortBlocks, nil); err != nil {
			t.Fatalf("resumeParkedTurnInternal failed: %v", err)
		}

		got1 := <-call1.ResultChan
		if !strings.Contains(fmt.Sprint(got1["content"]), "INTERRUPT_PAYLOAD_FALLBACK_1") {
			t.Fatalf("when all ActiveWaiters==0, expected relayed Call1 to be primary, got Call1=%+v", got1)
		}
		got2 := <-call2.ResultChan
		if !strings.Contains(fmt.Sprint(got2["content"]), "Host user interrupted the pending tool execution") {
			t.Fatalf("expected non-primary Call2 to get stub, got Call2=%+v", got2)
		}
	})

	t.Run("non_pending_parked_beats_pending_sibling_when_all_waiters_zero", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		sess := NewAcpProjectSession("sid:v254-fallback-2:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009962"
		sess.SessionID = sid
		sess.PromptInFlight = true

		call1 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call1", Name: "Read"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			PreDispatched: false,
			ActiveWaiters: 0,
		}
		call2 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call2", Name: "Bash"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			PreDispatched: true,
			ActiveWaiters: 0,
		}
		sess.ParkedCalls = map[string]*ParkedMcpCall{"acp_call1": call1, "acp_call2": call2}
		sess.PendingSiblingCalls = []*ParkedMcpCall{call2}
		sess.LastDeliveredCallIDs = []string{"acp_call1", "acp_call2"}

		resolveInterruptTurnAsync(sess, "FALLBACK_NON_PENDING_OK")
		var fd atomic.Int64
		abortBlocks := []map[string]any{{"type": "text", "text": "INTERRUPT_PAYLOAD_FALLBACK_2"}}
		if _, err := sess.resumeParkedTurnInternal(context.Background(), nil, nil, nil, time.Now(), &fd, abortBlocks, nil); err != nil {
			t.Fatalf("resumeParkedTurnInternal failed: %v", err)
		}

		got1 := <-call1.ResultChan
		if !strings.Contains(fmt.Sprint(got1["content"]), "INTERRUPT_PAYLOAD_FALLBACK_2") {
			t.Fatalf("expected non-pending Call1 to beat pending sibling Call2, got Call1=%+v", got1)
		}
		got2 := <-call2.ResultChan
		if !strings.Contains(fmt.Sprint(got2["content"]), "Host user interrupted the pending tool execution") {
			t.Fatalf("expected pending sibling Call2 to get stub, got Call2=%+v", got2)
		}
	})

	t.Run("relayed_only_beats_pending_sibling_when_all_waiters_zero", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		sess := NewAcpProjectSession("sid:v254-fallback-3:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009963"
		sess.SessionID = sid
		sess.PromptInFlight = true

		call1 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call1", Name: "Read"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			ActiveWaiters: 0,
		}
		call2 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call2", Name: "Bash"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			PreDispatched: true,
			ActiveWaiters: 0,
		}
		sess.RelayedCalls = map[string]*ParkedMcpCall{"acp_call1": call1}
		sess.ParkedCalls = map[string]*ParkedMcpCall{"acp_call2": call2}
		sess.PendingSiblingCalls = []*ParkedMcpCall{call2}
		sess.LastDeliveredCallIDs = []string{"acp_call1", "acp_call2"}

		resolveInterruptTurnAsync(sess, "FALLBACK_RELAYED_OVER_SIB_OK")
		var fd atomic.Int64
		abortBlocks := []map[string]any{{"type": "text", "text": "INTERRUPT_PAYLOAD_FALLBACK_3"}}
		if _, err := sess.resumeParkedTurnInternal(context.Background(), nil, nil, nil, time.Now(), &fd, abortBlocks, nil); err != nil {
			t.Fatalf("resumeParkedTurnInternal failed: %v", err)
		}

		got1 := <-call1.ResultChan
		if !strings.Contains(fmt.Sprint(got1["content"]), "INTERRUPT_PAYLOAD_FALLBACK_3") {
			t.Fatalf("expected RelayedCalls Call1 to beat pending sibling Call2, got Call1=%+v", got1)
		}
		got2 := <-call2.ResultChan
		if !strings.Contains(fmt.Sprint(got2["content"]), "Host user interrupted the pending tool execution") {
			t.Fatalf("expected pending sibling Call2 to get stub, got Call2=%+v", got2)
		}
	})

	t.Run("pending_sibling_used_when_no_other_candidates", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		sess := NewAcpProjectSession("sid:v254-fallback-4:u:1", "/tmp", "")
		sid := "00000000-0000-4000-8000-000000009964"
		sess.SessionID = sid
		sess.PromptInFlight = true

		call2 := &ParkedMcpCall{
			Call:          ToolCallItem{ID: "acp_call2", Name: "Bash"},
			SessionID:     sid,
			ResultChan:    make(chan map[string]any, 1),
			Delivered:     true,
			PreDispatched: true,
			ActiveWaiters: 0,
		}
		sess.ParkedCalls = map[string]*ParkedMcpCall{"acp_call2": call2}
		sess.PendingSiblingCalls = []*ParkedMcpCall{call2}
		sess.LastDeliveredCallIDs = []string{"acp_call2"}

		resolveInterruptTurnAsync(sess, "FALLBACK_PENDING_ONLY_OK")
		var fd atomic.Int64
		abortBlocks := []map[string]any{{"type": "text", "text": "INTERRUPT_PAYLOAD_FALLBACK_4"}}
		if _, err := sess.resumeParkedTurnInternal(context.Background(), nil, nil, nil, time.Now(), &fd, abortBlocks, nil); err != nil {
			t.Fatalf("resumeParkedTurnInternal failed: %v", err)
		}

		got2 := <-call2.ResultChan
		if !strings.Contains(fmt.Sprint(got2["content"]), "INTERRUPT_PAYLOAD_FALLBACK_4") {
			t.Fatalf("expected pending sibling Call2 to be selected when no non-pending candidate exists, got %+v", got2)
		}
	})
}

func TestV254InterruptWaiter_ActiveWaitersNoLeakAcrossExits(t *testing.T) {
	t.Run("ctx_cancel", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		t.Setenv("AGY_TOOL_RELAY_MS", "2000")
		initConfig()

		s := NewAcpProjectSession("sid:v254-leak-ctx:u:1", "/tmp", "")
		s.SessionID = "00000000-0000-4000-8000-000000009971"
		entry := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_ctx", Name: "Read"},
			SessionID:  s.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s.mu.Lock()
		s.ParkedCalls[entry.Call.ID] = entry
		s.mu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan map[string]any, 1)
		go func() {
			done <- s.awaitParkedEntry(ctx, entry)
		}()

		waitForActiveWaiters(t, s, entry, 1)
		cancel()

		res := <-done
		if isErr, _ := res["isError"].(bool); !isErr || !strings.Contains(fmt.Sprint(res["content"]), "context cancelled") {
			t.Fatalf("expected context cancelled error, got %+v", res)
		}
		waitForActiveWaiters(t, s, entry, 0)
	})

	t.Run("relay_exit", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		t.Setenv("AGY_TOOL_RELAY_MS", "30")
		t.Setenv("AGY_MAX_TOOL_RELAYS", "3")
		initConfig()

		s := NewAcpProjectSession("sid:v254-leak-relay:u:1", "/tmp", "")
		s.SessionID = "00000000-0000-4000-8000-000000009972"
		entry := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_relay", Name: "Bash"},
			SessionID:  s.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s.mu.Lock()
		s.ParkedCalls[entry.Call.ID] = entry
		s.mu.Unlock()

		res := s.awaitParkedEntry(context.Background(), entry)
		if !strings.Contains(fmt.Sprint(res["content"]), AwaitToolName) {
			t.Fatalf("expected relay instruction, got %+v", res)
		}
		s.mu.Lock()
		gotWaiters := entry.ActiveWaiters
		relayed := s.RelayedCalls[entry.Call.ID]
		s.mu.Unlock()
		if gotWaiters != 0 {
			t.Fatalf("expected ActiveWaiters == 0 after relay exit, got %d", gotWaiters)
		}
		if relayed != entry {
			t.Fatalf("expected entry tracked in RelayedCalls after relay exit")
		}
	})

	t.Run("normal_result_return", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		t.Setenv("AGY_TOOL_RELAY_MS", "2000")
		initConfig()

		s := NewAcpProjectSession("sid:v254-leak-ok:u:1", "/tmp", "")
		s.SessionID = "00000000-0000-4000-8000-000000009973"
		entry := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_ok", Name: "Read"},
			SessionID:  s.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s.mu.Lock()
		s.ParkedCalls[entry.Call.ID] = entry
		s.mu.Unlock()

		done := make(chan map[string]any, 1)
		go func() {
			done <- s.awaitParkedEntry(context.Background(), entry)
		}()

		waitForActiveWaiters(t, s, entry, 1)
		entry.ResultChan <- map[string]any{
			"content": []map[string]any{{"type": "text", "text": "NORMAL_RESULT_OK"}},
		}

		res := <-done
		if !strings.Contains(fmt.Sprint(res["content"]), "NORMAL_RESULT_OK") {
			t.Fatalf("expected NORMAL_RESULT_OK, got %+v", res)
		}
		waitForActiveWaiters(t, s, entry, 0)
	})

	t.Run("hibernation_cap_and_waitLive_fallback_exits", func(t *testing.T) {
		setupM2IsolatedEnv(t)
		t.Setenv("AGY_TOOL_RELAY_MS", "25")
		t.Setenv("AGY_MAX_TOOL_RELAYS", "0")
		initConfig()

		// 1. Hibernation exit when maxRelays=0 and session is idle.
		s1 := NewAcpProjectSession("sid:v254-leak-hib:u:1", "/tmp", "")
		s1.SessionID = "00000000-0000-4000-8000-000000009974"
		e1 := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_hib", Name: "Bash"},
			SessionID:  s1.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s1.mu.Lock()
		s1.ParkedCalls[e1.Call.ID] = e1
		s1.mu.Unlock()
		res1 := s1.awaitParkedEntry(context.Background(), e1)
		if !strings.Contains(fmt.Sprint(res1["content"]), "Session hibernated") {
			t.Fatalf("expected Session hibernated, got %+v", res1)
		}
		waitForActiveWaiters(t, s1, e1, 0)

		// 2. waitLive fallback exit when HibernateIfSession yields because s.IsBusy == true.
		s2 := NewAcpProjectSession("sid:v254-leak-waitlive:u:1", "/tmp", "")
		s2.SessionID = "00000000-0000-4000-8000-000000009975"
		s2.IsBusy = true
		e2 := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_waitlive", Name: "Bash"},
			SessionID:  s2.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s2.mu.Lock()
		s2.ParkedCalls[e2.Call.ID] = e2
		s2.mu.Unlock()
		res2 := s2.awaitParkedEntry(context.Background(), e2)
		if !strings.Contains(fmt.Sprint(res2["content"]), AwaitToolName) {
			t.Fatalf("expected waitLive relay instruction when busy, got %+v", res2)
		}
		waitForActiveWaiters(t, s2, e2, 0)
	})
}
