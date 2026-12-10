package cache

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestHasPeerSourceResolvesPeerNames(t *testing.T) {
	orig := lookupHostContext
	lookupHostContext = func(_ context.Context, host string) ([]string, error) {
		if host == "proxy-b" {
			return []string{"10.1.2.3"}, nil
		}
		return nil, errors.New("no such host")
	}
	defer func() { lookupHostContext = orig }()
	pc := NewPeerCache(PeerConfig{
		SelfAddr:         "proxy-a:3100",
		DiscoveryType:    "static",
		StaticPeers:      "proxy-a:3100,proxy-b:3100,10.9.9.9:3100",
		Timeout:          50 * time.Millisecond,
		ResolvePeerAddrs: true,
	})
	defer pc.Close()
	deadline := time.Now().Add(2 * time.Second)
	for !pc.HasPeerSource("10.1.2.3") && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	for host, want := range map[string]bool{"10.1.2.3": true, "10.9.9.9": true, "proxy-b": true, "10.7.7.7": false} {
		if got := pc.HasPeerSource(host); got != want {
			t.Errorf("HasPeerSource(%q) = %v, want %v", host, got, want)
		}
	}
	// The legacy allowlist path is unchanged: it knows listed names and addresses only.
	if pc.HasPeerHost("10.1.2.3") {
		t.Error("HasPeerHost must not read resolved addresses")
	}
	var nilPC *PeerCache
	if nilPC.HasPeerSource("10.1.2.3") {
		t.Error("a nil peer cache has no peers")
	}
}

func TestPeerAddrsAreNotResolvedUnlessAsked(t *testing.T) {
	orig := lookupHostContext
	called := make(chan string, 4)
	lookupHostContext = func(_ context.Context, host string) ([]string, error) {
		called <- host
		return []string{"10.1.2.3"}, nil
	}
	defer func() { lookupHostContext = orig }()
	pc := NewPeerCache(PeerConfig{SelfAddr: "proxy-a:3100", DiscoveryType: "static", StaticPeers: "proxy-a:3100,proxy-b:3100", Timeout: 50 * time.Millisecond})
	defer pc.Close()
	select {
	case host := <-called:
		t.Fatalf("looked up %q with ResolvePeerAddrs off", host)
	case <-time.After(300 * time.Millisecond):
	}
	if pc.HasPeerSource("10.1.2.3") {
		t.Fatal("an address was resolved with the lookups off")
	}
}

func TestPeerAddrLookupEndsWithClose(t *testing.T) {
	orig := lookupHostContext
	started := make(chan struct{}, 1)
	ended := make(chan struct{})
	lookupHostContext = func(ctx context.Context, host string) ([]string, error) {
		started <- struct{}{}
		<-ctx.Done()
		close(ended)
		return nil, ctx.Err()
	}
	defer func() { lookupHostContext = orig }()
	pc := NewPeerCache(PeerConfig{SelfAddr: "proxy-a:3100", DiscoveryType: "static", StaticPeers: "proxy-b:3100", Timeout: 50 * time.Millisecond, ResolvePeerAddrs: true})
	<-started
	pc.Close()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("a lookup in flight outlived Close")
	}
}
