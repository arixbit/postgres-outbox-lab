package outbox

import "testing"

func TestNewStoreDefaultRelayID(t *testing.T) {
	store := NewStore(nil, "")
	if store.relayID != "relay-1" {
		t.Fatalf("relayID = %q, want relay-1", store.relayID)
	}
}
