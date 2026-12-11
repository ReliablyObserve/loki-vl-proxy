package metrics

import (
	"sync/atomic"
	"time"
)

// The fleet single flight (internal/proxy/fleet_flight.go): a replica that misses a query or query_range answer in
// every cache tier asks the key's owner in the peer ring to run or join the VictoriaLogs call, and makes its own call
// when the owner cannot answer. Every label comes from a fixed set, so the series count is bounded.

// FleetFlightRole is the part a request had in a fleet flight.
type FleetFlightRole uint8

const (
	// FleetFlightLeader: on the owner, a peer's request that led the owner's flight (the VictoriaLogs call ran here,
	// once for the fleet).
	FleetFlightLeader FleetFlightRole = iota
	// FleetFlightJoinerRemote: on the owner, a peer's request answered with no call of its own (it joined the owner's
	// flight in progress, or read the owner's response cache).
	FleetFlightJoinerRemote
	// FleetFlightJoinerLocal: on the asking replica, a request that waited on its own replica for the answer that
	// replica read from the owner (a follower of the local flight whose leader asked the owner).
	FleetFlightJoinerLocal
	fleetFlightRoleCount
)

var fleetFlightRoleNames = [fleetFlightRoleCount]string{"leader", "joiner_remote", "joiner_local"}

// String is the role's label value.
func (r FleetFlightRole) String() string {
	if r < fleetFlightRoleCount {
		return fleetFlightRoleNames[r]
	}
	return "leader"
}

// FleetFlightFallback is why a replica made its own VictoriaLogs call for a key whose owner it asked.
type FleetFlightFallback uint8

const (
	// FleetFlightOwnerDown: the owner refused the connection, or its breaker was open (no round trip).
	FleetFlightOwnerDown FleetFlightFallback = iota
	// FleetFlightOwnerTimeout: the owner did not accept within -fleet-flight-owner-timeout.
	FleetFlightOwnerTimeout
	// FleetFlightOwnerBusy: the owner already served -fleet-flight-max-joiners peers' requests.
	FleetFlightOwnerBusy
	// FleetFlightOwnerLost: the owner accepted and then stopped answering (its connection broke, it restarted, or
	// it sent nothing for three heartbeats).
	FleetFlightOwnerLost
	// FleetFlightUnshared: the owner had no answer a follower of a local flight would get (its own cancellation,
	// timeout, queue or defect, a failure another request handed it, a success its response cache does not keep).
	FleetFlightUnshared
	// FleetFlightKeyMismatch: the owner computed another key for the request (another build, configuration or
	// VictoriaLogs release), or did not serve it as a cached query.
	FleetFlightKeyMismatch
	// FleetFlightTooLarge: the owner's answer passed what the asking replica's response cache keeps.
	FleetFlightTooLarge
	// FleetFlightRefused: the owner refused the request (401: no or another peer token; 403: this replica's source
	// address is not in the owner's peer set). A settings difference between replicas, not an owner that is down.
	FleetFlightRefused
	fleetFlightFallbackCount
)

var fleetFlightFallbackNames = [fleetFlightFallbackCount]string{"owner_down", "owner_timeout", "owner_busy", "owner_lost", "unshared", "key_mismatch", "too_large", "refused"}

// String is the reason's label value.
func (f FleetFlightFallback) String() string {
	if f < fleetFlightFallbackCount {
		return fleetFlightFallbackNames[f]
	}
	return "owner_lost"
}

// fleetFlightWaitBounds are the owner wait histogram's upper bounds in seconds: from a cached answer on the owner
// (under a millisecond) to a long VictoriaLogs call.
var fleetFlightWaitBounds = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

type fleetFlightSignals struct {
	roles      [fleetFlightRoleCount]atomic.Int64
	fallbacks  [fleetFlightFallbackCount]atomic.Int64
	waitCounts [17]atomic.Int64 // len(fleetFlightWaitBounds)+1
	waitNanos  atomic.Int64
	waitCount  atomic.Int64
}

// RecordFleetFlightRole counts n requests that had role in a fleet flight.
func (m *Metrics) RecordFleetFlightRole(role FleetFlightRole, n int64) {
	if m == nil || role >= fleetFlightRoleCount || n <= 0 {
		return
	}
	m.fleetFlight.roles[role].Add(n)
}

// RecordFleetFlightFallback counts a request answered with its own VictoriaLogs call after asking the key's owner.
func (m *Metrics) RecordFleetFlightFallback(reason FleetFlightFallback) {
	if m == nil || reason >= fleetFlightFallbackCount {
		return
	}
	m.fleetFlight.fallbacks[reason].Add(1)
}

// RecordFleetFlightOwnerWait records how long a request waited for the answer its key's owner gave.
func (m *Metrics) RecordFleetFlightOwnerWait(d time.Duration) {
	if m == nil {
		return
	}
	seconds := d.Seconds()
	i := len(fleetFlightWaitBounds)
	for b, bound := range fleetFlightWaitBounds {
		if seconds <= bound {
			i = b
			break
		}
	}
	s := &m.fleetFlight
	s.waitCounts[i].Add(1)
	s.waitNanos.Add(int64(max(d, 0)))
	s.waitCount.Add(1)
}

func (m *Metrics) fleetFlightSignalMetrics() []signalMetric {
	s := &m.fleetFlight
	roles := signalMetric{name: "loki_vl_proxy_fleet_flight_requests_total", kind: "counter",
		help: "Requests by their part in a fleet single flight (one VictoriaLogs call per cold query or query_range key across the replicas, run by the key's owner in the peer ring): leader (on the owner, a peer's request that ran the call), joiner_remote (on the owner, a peer's request answered with no call of its own) and joiner_local (on the asking replica, a request that waited for the answer its replica read from the owner)."}
	for r := range fleetFlightRoleCount {
		roles.points = append(roles.points, signalPoint{labels: []signalLabel{{"role", fleetFlightRoleNames[r]}}, value: s.roles[r].Load()})
	}
	fallbacks := signalMetric{name: "loki_vl_proxy_fleet_flight_fallbacks_total", kind: "counter",
		help: "Requests a replica answered with its own VictoriaLogs call after asking the key's owner, by reason: owner_down (refused, or its breaker open), owner_timeout (no acceptance within -fleet-flight-owner-timeout), owner_busy (the owner serves -fleet-flight-max-joiners peers' requests), owner_lost (the owner stopped answering after it accepted), refused (the owner answered 401 or 403: another peer token, or this replica's address is not in its peer set), unshared (the owner had no answer a local follower would get: its own cancellation, timeout, queue or defect, or a success its response cache does not keep), key_mismatch (the owner computes another key: another build, configuration or release) and too_large (the answer passed the response cache's entry bound)."}
	for r := range fleetFlightFallbackCount {
		fallbacks.points = append(fallbacks.points, signalPoint{labels: []signalLabel{{"reason", fleetFlightFallbackNames[r]}}, value: s.fallbacks[r].Load()})
	}
	wait := signalMetric{name: "loki_vl_proxy_fleet_flight_owner_wait_seconds", kind: "histogram", unit: "s",
		help: "Time a request waited for the answer of its key's owner in the peer ring, for the answers it used: the owner's VictoriaLogs call, or less when it joined a call in progress or read its cache."}
	h := newSignalHistogram(fleetFlightWaitBounds)
	for i := range h.counts {
		h.counts[i] = s.waitCounts[i].Load()
	}
	h.sum = time.Duration(s.waitNanos.Load()).Seconds()
	h.count = s.waitCount.Load()
	wait.points = append(wait.points, signalPoint{hist: h})
	return []signalMetric{roles, fallbacks, wait}
}
