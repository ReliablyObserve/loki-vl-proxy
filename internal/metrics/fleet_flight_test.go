package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The fleet flight counters export one series per fixed role and reason, and the owner wait histogram; values out of
// the fixed sets and a nil Metrics are ignored.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlightMetrics(t *testing.T) {
	var nilMetrics *Metrics
	nilMetrics.RecordFleetFlightRole(FleetFlightLeader, 1)
	nilMetrics.RecordFleetFlightFallback(FleetFlightOwnerDown)
	nilMetrics.RecordFleetFlightOwnerWait(time.Millisecond)

	m := NewMetrics()
	m.RecordFleetFlightRole(FleetFlightLeader, 1)
	m.RecordFleetFlightRole(FleetFlightJoinerLocal, 3)
	m.RecordFleetFlightRole(FleetFlightJoinerRemote, 0) // nothing to count
	m.RecordFleetFlightRole(fleetFlightRoleCount, 1)
	m.RecordFleetFlightFallback(FleetFlightOwnerTimeout)
	m.RecordFleetFlightFallback(fleetFlightFallbackCount)
	m.RecordFleetFlightOwnerWait(2 * time.Millisecond)
	m.RecordFleetFlightOwnerWait(2 * time.Minute) // past the last bound
	rec := httptest.NewRecorder()
	m.Handler(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`loki_vl_proxy_fleet_flight_requests_total{role="leader"} 1`,
		`loki_vl_proxy_fleet_flight_requests_total{role="joiner_local"} 3`,
		`loki_vl_proxy_fleet_flight_requests_total{role="joiner_remote"} 0`,
		`loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_timeout"} 1`,
		`loki_vl_proxy_fleet_flight_fallbacks_total{reason="key_mismatch"} 0`,
		`loki_vl_proxy_fleet_flight_owner_wait_seconds_count 2`,
		`loki_vl_proxy_fleet_flight_owner_wait_seconds_bucket{le="0.0025"} 1`,
		`loki_vl_proxy_fleet_flight_owner_wait_seconds_bucket{le="+Inf"} 2`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %s", want)
		}
	}
	for r, want := range map[FleetFlightRole]string{FleetFlightLeader: "leader", FleetFlightJoinerRemote: "joiner_remote", FleetFlightJoinerLocal: "joiner_local", fleetFlightRoleCount: "leader"} {
		if r.String() != want {
			t.Errorf("role %d: %q", r, r.String())
		}
	}
	if FleetFlightTooLarge.String() != "too_large" || fleetFlightFallbackCount.String() != "owner_lost" {
		t.Errorf("reasons: %q %q", FleetFlightTooLarge.String(), fleetFlightFallbackCount.String())
	}
	if ServedSharedFleet.String() != "shared_fleet" || ReuseFleetFlight >= reuseLayerCount {
		t.Errorf("served %q", ServedSharedFleet.String())
	}
}
