package proxy

import (
	"net/http"
	"slices"
	"testing"
	"time"
)

// benchmarkFleetFlightAsk times a client request on a replica that misses its key in every tier (purged before each
// request) on a two-replica fleet: with fleet set, the replica asks the key's owner, which holds the answer in its
// response cache (the shortest owner round trip: connect from the pool, the owner's route up to its key, the
// answer); without, the replica makes its own VictoriaLogs call to a local stub. p50 and p99 are reported in
// milliseconds.
func benchmarkFleetFlightAsk(b *testing.B, fleet bool) {
	quietDefaultLog(b)
	fp := newFleetPeers(b, 2, func(_ int, cfg *Config) { cfg.FleetFlight.Disabled = !fleet })
	asker, owner := 0, 1
	if fleet {
		owner = fp.owner(b, fleetInstantTarget, "team-a")
		asker = 1 - owner
	}
	if a := fp.get(b, owner, fleetInstantTarget, "team-a"); a.code != http.StatusOK {
		b.Fatalf("warm the owner: %d %s", a.code, a.body)
	}
	took := make([]time.Duration, 0, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		fp.proxies[asker].purgeLocalCaches()
		b.StartTimer()
		a := fp.get(b, asker, fleetInstantTarget, "team-a")
		if a.code != http.StatusOK {
			b.Fatalf("%d %s", a.code, a.body)
		}
		took = append(took, a.took)
	}
	b.StopTimer()
	slices.Sort(took)
	b.ReportMetric(float64(took[len(took)/2].Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(took[len(took)*99/100].Microseconds())/1000, "p99-ms")
}

func BenchmarkFleetFlightOwnerAnswer(b *testing.B)   { benchmarkFleetFlightAsk(b, true) }
func BenchmarkFleetFlightLocalVLAnswer(b *testing.B) { benchmarkFleetFlightAsk(b, false) }
