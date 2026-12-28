package cache

import (
	"net/http"
	"sync"
	"testing"
	"time"
)

// PushesPending (loki_vl_proxy_peer_cache_push_pending) counts the pushes a writer has queued or is sending: it holds
// every write a slow replica has not taken yet, and is 0 once each one landed. A fleet reads it to know that a
// replica it asks next finds what was written elsewhere (issue #2144: the delivered-push count alone holds still while
// pushes wait on a loaded host). A push that went to the push buffer is counted by the buffer instead, and a replayed
// one again while it is being sent.
//
// conformance: quality/fleet-rf2-query-steps-reach-peers, peer-cache-replication, peer-cache-push-replay
func TestPeerPushPending_CountsQueuedAndInFlightPushes(t *testing.T) {
	f := newReplFleet(t, 3, 2, true, 5*time.Second)
	writer, peer := 0, 1
	pc := f.nodes[writer].pc
	keys := f.keysWith(10, writer, peer)
	// The replica holds every set until resume, then takes it.
	release := make(chan struct{})
	inner := f.nodes[peer].handler.Load().(http.Handler)
	f.nodes[peer].handler.Store(http.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_cache/set" {
			<-release
		}
		inner.ServeHTTP(w, r)
	})))
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	defer resume()
	if n := pc.PushesPending(); n != 0 {
		t.Fatalf("%d pushes pending before any write", n)
	}
	for _, key := range keys {
		f.nodes[writer].c.SetWithTTL(key, []byte("v-"+key), 10*time.Minute)
	}
	waitFor(t, "every push pending on the slow replica", func() bool { return pc.PushesPending() == int64(len(keys)) })
	if got, ok := pc.Stats()["push_pending"].(int64); !ok || got != int64(len(keys)) {
		t.Fatalf("Stats push_pending %v, want %d", pc.Stats()["push_pending"], len(keys))
	}
	for _, key := range keys {
		if _, ok := f.nodes[peer].c.Peek(key); ok {
			t.Fatalf("%s reached the paused replica", key)
		}
	}
	resume()
	waitFor(t, "every push landed", func() bool { return pc.PushesPending() == 0 })
	for _, key := range keys {
		if v, ok := f.nodes[peer].c.Peek(key); !ok || string(v) != "v-"+key {
			t.Fatalf("pending is 0 but %s did not reach the replica: %q %v", key, v, ok)
		}
	}
	if pc.WTPushes.Load() != int64(len(keys)) {
		t.Fatalf("%d pushes delivered, want %d", pc.WTPushes.Load(), len(keys))
	}
}

// A push whose replica timed out goes to the push buffer: it leaves the pending count (a stopped replica's backlog
// would otherwise hold it above 0 for as long as the replica is away) and is counted again while it is replayed.
//
// conformance: peer-cache-push-replay
func TestPeerPushPending_BufferedPushesLeaveTheCount(t *testing.T) {
	const timeout = 200 * time.Millisecond
	f := newReplFleet(t, 3, 2, true, timeout)
	writer, peer := 0, 1
	f.shortCooldown(writer, peer, 400*time.Millisecond)
	pc := f.nodes[writer].pc
	keys := f.keysWith(5, writer, peer)
	resume := f.pause(peer)
	defer resume()
	for _, key := range keys {
		f.nodes[writer].c.SetWithTTL(key, []byte("v-"+key), 10*time.Minute)
	}
	waitFor(t, "every push in the buffer", func() bool {
		entries, _ := pc.Stats()["push_buffer_entries"].(int)
		return entries == len(keys)
	})
	if n := pc.PushesPending(); n != 0 {
		t.Fatalf("%d pushes pending with every push in the buffer", n)
	}
	resume()
	waitFor(t, "the replay", func() bool { return pc.PushReplayed.Load() == int64(len(keys)) })
	waitFor(t, "nothing pending after the replay", func() bool { return pc.PushesPending() == 0 })
}
