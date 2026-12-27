package cache

import (
	"sync/atomic"
	"testing"
	"time"
)

// A replay that takes pushes from the push buffer counts them as pending before any reader can miss them, and a
// replay that puts them back leaves the count only once the buffer holds them again: while the peer is away every
// push is in the buffer or pending at every moment the buffer changes, never in neither.
//
// conformance: peer-cache-push-replay
func TestPeerReplayPending_AReplayedPushIsAlwaysCounted(t *testing.T) {
	const timeout = 200 * time.Millisecond
	f := newReplFleet(t, 3, 2, true, timeout)
	writer, peer := 0, 1
	f.shortCooldown(writer, peer, 100*time.Millisecond)
	pc := f.nodes[writer].pc
	keys := f.keysWith(5, writer, peer)
	var moves, lost atomic.Int64
	pc.pushBuf.mu.Lock()
	pc.pushBuf.moved = func() { // under the buffer's lock
		moves.Add(1)
		if seen := int64(pc.pushBuf.entries) + pc.PushesPending(); seen < int64(len(keys)) {
			lost.Store(int64(len(keys)) - seen)
		}
	}
	pc.pushBuf.mu.Unlock()
	resume := f.pause(peer)
	defer resume()
	for _, key := range keys {
		f.nodes[writer].c.SetWithTTL(key, []byte("v-"+key), 10*time.Minute)
	}
	waitFor(t, "every push in the buffer", func() bool {
		entries, _ := pc.Stats()["push_buffer_entries"].(int)
		return entries == len(keys)
	})
	// The replayer takes and puts back pushes while the peer stays away.
	waitFor(t, "a few replay rounds", func() bool { return moves.Load() >= 6 })
	if n := lost.Load(); n != 0 {
		t.Fatalf("%d pushes neither in the buffer nor pending as the buffer changed", n)
	}
	resume()
	waitFor(t, "the replay", func() bool { return pc.PushReplayed.Load() == int64(len(keys)) })
	waitFor(t, "nothing pending after the replay", func() bool { return pc.PushesPending() == 0 })
}
