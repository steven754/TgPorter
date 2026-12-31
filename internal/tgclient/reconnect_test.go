package tgclient

import (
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
	cs := &clientState{kind: "user", state: "authorized", authorized: true, username: "x"}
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
