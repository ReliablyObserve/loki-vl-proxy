package cache

import (
	"errors"
	"testing"
	"time"
)

func TestHasPeerSourceResolvesPeerNames(t *testing.T) {
	orig := lookupHost
	lookupHost = func(host string) ([]string, error) {
		if host == "proxy-b" {
			return []string{"10.1.2.3"}, nil
		}
		return nil, errors.New("no such host")
	}
	defer func() { lookupHost = orig }()
	pc := NewPeerCache(PeerConfig{
		SelfAddr:      "proxy-a:3100",
		DiscoveryType: "static",
		StaticPeers:   "proxy-a:3100,proxy-b:3100,10.9.9.9:3100",
		Timeout:       50 * time.Millisecond,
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
