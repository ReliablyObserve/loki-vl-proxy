package cache

import (
	"sync/atomic"
	"testing"
	"time"
)

// A queued push that goes to the push buffer leaves the pending count before any reader can see it in the buffer:
// at the moment the buffer holds it, PushesPending no longer counts it, so a reader never finds every push in the
// buffer with some still pending (TestPeerPushPending_BufferedPushesLeaveTheCount flaked on that window in CI).
//
// conformance: peer-cache-push-replay
func TestPeerPushPending_ABufferedPushIsNeverCountedTwice(t *testing.T) {
	const timeout = 200 * time.Millisecond
	f := newReplFleet(t, 3, 2, true, timeout)
	writer, peer := 0, 1
	f.shortCooldown(writer, peer, 400*time.Millisecond)
	pc := f.nodes[writer].pc
	keys := f.keysWith(5, writer, peer)
	var held, twice atomic.Int64
	pc.pushBuf.mu.Lock()
	pc.pushBuf.held = func() {
		held.Add(1)
		if n := pc.PushesPending(); n != 0 {
			twice.Store(n)
		}
	}
	pc.pushBuf.mu.Unlock()
	resume := f.pause(peer)
	defer resume()
	for _, key := range keys {
		f.nodes[writer].c.SetWithTTL(key, []byte("v-"+key), 10*time.Minute)
		// One push at a time: the next is queued once this one is in the buffer.
		waitFor(t, "the push in the buffer", func() bool { return held.Load() > 0 })
		if n := twice.Load(); n != 0 {
			t.Fatalf("%d pushes pending at the moment the buffer held key %s", n, key)
		}
		held.Store(0)
	}
}
