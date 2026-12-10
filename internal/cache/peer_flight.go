package cache

import (
	"context"
	"errors"
)

// The peer breaker as the fleet single flight reads it (internal/proxy/fleet_flight.go): a replica asks a key's
// owner to run or join a VictoriaLogs call over the peers' own route, and the owner's breaker decides, like for any
// peer read, whether it is asked at all.

// FlightAllowed reports whether addr may be asked now: its breaker lets reads through and it is not slow right now.
// It makes no call.
func (pc *PeerCache) FlightAllowed(addr string) bool {
	if pc == nil {
		return false
	}
	return pc.peerReadAllowed(addr)
}

// NoteFlightCall records the end of a call to addr: err nil is an answer, anything else a failure of the peer. A
// timeout counts towards the breaker's failure threshold like any failure and does not suspend the peer: the flight's
// acceptance timeout is short, and one slow acceptance (a pause of the owner's runtime) must not take the peer out of
// every other peer read for the cooldown. callCtx is the call's context: a call its own caller cancelled is no
// failure of the peer.
func (pc *PeerCache) NoteFlightCall(addr string, callCtx context.Context, err error) {
	if pc == nil {
		return
	}
	switch {
	case err == nil:
		pc.recordPeerSuccess(addr)
	case errors.Is(callCtx.Err(), context.Canceled):
		// The caller went away: no failure of the peer.
	case classifyPeerFetchError(err) == "timeout":
		pc.recordPeerFailure(addr)
	default:
		pc.recordPeerCallError(addr, callCtx, err)
	}
}
