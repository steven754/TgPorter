package tgclient

import (
	"testing"

	"github.com/steven754/TgPorter/internal/store"
)

func TestBotAllowedEmptyWhitelistOwnerOnly(t *testing.T) {
	m := &Manager{}
	st := store.Settings{OwnerUserID: 42}
	if !m.botAllowed(42, "owner", st) {
		t.Fatal("owner rejected with empty whitelist")
	}
	if m.botAllowed(43, "other", st) {
		t.Fatal("stranger allowed with empty whitelist")
	}
	st.AllowedUsers = []int64{43}
	if m.botAllowed(42, "owner", st) {
		t.Fatal("owner allowed despite explicit whitelist")
	}
	if !m.botAllowed(43, "other", st) {
		t.Fatal("whitelisted rejected")
	}
}
