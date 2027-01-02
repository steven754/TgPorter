package tgclient

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
)

func TestSupervisorDelay(t *testing.T) {
	if d := supervisorDelay(0, false); d != 2*time.Second {
		t.Fatalf("first retry delay %v, want 2s", d)
	}
	if d := supervisorDelay(10, false); d != 60*time.Second {
		t.Fatalf("capped delay %v, want 60s", d)
	}
	if d := supervisorDelay(0, true); d != 30*time.Second {
		t.Fatalf("auth-key first delay %v, want 30s", d)
	}
	if d := supervisorDelay(10, true); d != 120*time.Second {
		t.Fatalf("auth-key capped delay %v, want 120s", d)
	}
}

// The backoff wrapper must surface reconnect progress and restore the
// authorized state when the connection becomes ready again.
func TestReconnectBackoffState(t *testing.T) {
	m := &Manager{logf: func(string, string, string, ...any) {}}
	cs := &clientState{kind: "user", state: "authorized", authorized: true, username: "x", client: fakeDownloadClient{}}
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = 500 * time.Millisecond
	rb := &reconnectBackoff{inner: b, m: m, kind: "user", cs: cs}

	d := rb.NextBackOff()
	if d <= 0 || d > 2*time.Second {
		t.Fatalf("first reconnect delay %v, want fast (<=2s)", d)
	}
	state, _, _, _, attempt, next := cs.snapshot()
	if state != "reconnecting" || attempt != 1 || next.IsZero() {
		t.Fatalf("after NextBackOff state=%q attempt=%d next=%v", state, attempt, next)
	}
	rb.Reset()
	state, _, _, _, attempt, next = cs.snapshot()
	if state != "authorized" || attempt != 0 || !next.IsZero() {
		t.Fatalf("after Reset state=%q attempt=%d next=%v", state, attempt, next)
	}
	// Never-logged-in client must not flip to authorized on conn ready.
	cs2 := &clientState{kind: "user", state: "connecting"}
	rb2 := &reconnectBackoff{inner: backoff.NewExponentialBackOff(), m: m, kind: "user", cs: cs2}
	rb2.NextBackOff()
	rb2.Reset()
	if state, _, _, _, _, _ := cs2.snapshot(); state == "authorized" {
		t.Fatal("unauthenticated client marked authorized")
	}
}

// Send-code diagnostics: phone normalization and stuck-stage reporting.
func TestNormalizePhoneAndFlowDiag(t *testing.T) {
	if got := normalizePhone(" +86 138-0000-0000 "); got != "+8613800000000" {
		t.Fatalf("normalizePhone = %q", got)
	}
	f := &loginFlow{stage: "connecting", changed: make(chan struct{})}
	f.noteDial("149.154.167.50:443", 120*time.Millisecond, nil)
	if d := f.diag(); d == "" {
		t.Fatal("empty diag")
	} else {
		t.Log(d)
	}
}

func TestSuccessfulInteractiveSessionIsSupervised(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m := &Manager{logf: func(string, string, string, ...any) {}}
	cs := &clientState{kind: "user"}
	interactive := &loginFlow{stage: "authorized"}
	runs := 0
	m.supervise(ctx, cs, interactive, func(_ context.Context, c *clientState, flow *loginFlow) (bool, error) {
		runs++
		if runs == 1 {
			if flow != interactive {
				t.Fatal("missing login flow")
			}
			c.authorized = true
			return true, errors.New("connection reset by peer")
		}
		if flow != nil || c.state != "reconnecting" {
			t.Fatal("expected a stored-session reconnect")
		}
		return false, errUnauthorized
	})
	if runs != 2 || ctx.Err() != nil {
		t.Fatalf("expected two launches, got %d, %v", runs, ctx.Err())
	}
	runs = 0
	m.supervise(ctx, cs, interactive, func(context.Context, *clientState, *loginFlow) (bool, error) {
		runs++
		return false, errors.New("invalid verification code")
	})
	if runs != 1 {
		t.Fatal("retried before interactive authorization")
	}
}

func TestReconnectHandoffOnlyForLiveClient(t *testing.T) {
	m := &Manager{logf: func(string, string, string, ...any) {}}
	cs := &clientState{kind: "user", authorized: true, state: "authorized", client: fakeDownloadClient{}}
	m.user = cs
	rb := &reconnectBackoff{inner: backoff.NewExponentialBackOff(), m: m, cs: cs, kind: "user"}
	for i := 1; i <= 8; i++ {
		if stop := rb.NextBackOff() == backoff.Stop; stop != (i == 8) {
			t.Fatalf("unexpected handoff at attempt %d", i)
		}
	}
	if m.Ready() {
		t.Fatal("queue unblocked during reconnect")
	}
	cs.client = nil
	rb.Reset()
	if m.Ready() || cs.state == "authorized" {
		t.Fatal("backoff reset reported a dead client as logged in")
	}
	for i := 0; i < 10; i++ {
		if rb.NextBackOff() == backoff.Stop {
			t.Fatal("stopped initial connection")
		}
	}
	cs.client = fakeDownloadClient{}
	m.noteFlood(errors.New("FLOOD_WAIT_15"))
	if rb.NextBackOff() == backoff.Stop {
		t.Fatal("forced reconnect during flood wait")
	}
	rb.Reset()
	if !m.Ready() || !m.flooded() {
		t.Fatal("lost flood wait after reconnect")
	}
}

func TestStopTimeoutRetainsSessionOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cs := &clientState{state: "authorized", authorized: true, client: fakeDownloadClient{}, cancel: cancel, done: make(chan struct{})}
	m := &Manager{user: cs}
	if err := m.stopLocked("user", time.Millisecond); err == nil || ctx.Err() == nil || m.user != cs || m.Ready() {
		t.Fatal("lost track of a client still shutting down")
	}
	close(cs.done)
	if err := m.stopLocked("user", time.Second); err != nil || m.user == cs {
		t.Fatal("finished client not released")
	}
}

func TestRestartDuringLoginOrMigration(t *testing.T) {
	m := testManager(t, fakeDownloadClient{})
	before := m.user
	m.flow = &loginFlow{stage: "waiting_code"}
	if err := m.Restart("user"); err == nil || m.user != before {
		t.Fatal("restart during interactive login")
	}
	m.flow = nil
	st := m.settings()
	st.MigrationPending = true
	if err := m.st.SaveSettings(st); err != nil {
		t.Fatal(err)
	}
	if err := m.Restart("user"); err == nil || m.user != before {
		t.Fatal("restart during pending migration")
	}
}
