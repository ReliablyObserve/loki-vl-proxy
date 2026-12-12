package cache

import (
	"context"
	"errors"
	"testing"
)

// The fleet flight's view of the peer breaker: a nil peer cache allows nothing and records nothing; a failed call
// counts against the peer, an answered one clears it.
//
// conformance: peer-cache-fleet-single-flight
func TestPeerFlightBreaker(t *testing.T) {
	var none *PeerCache
	if none.FlightAllowed("a:1") {
		t.Fatal("a nil peer cache allowed a flight")
	}
	none.NoteFlightCall("a:1", context.Background(), nil)
	pc := NewPeerCache(PeerConfig{SelfAddr: "self:1", DiscoveryType: "static", StaticPeers: "self:1,peer:1", AuthToken: "t"})
	defer pc.Close()
	if !pc.FlightAllowed("peer:1") {
		t.Fatal("a fresh peer is not allowed")
	}
	for range 10 {
		pc.NoteFlightCall("peer:1", context.Background(), errors.New("connection reset"))
	}
	if pc.FlightAllowed("peer:1") {
		t.Fatal("a peer that failed ten calls is still allowed")
	}
	pc.NoteFlightCall("peer:1", context.Background(), nil)
	if pc.breaker("peer:1").failures.Load() != 0 {
		t.Fatal("an answered call left the failures counted")
	}
}
