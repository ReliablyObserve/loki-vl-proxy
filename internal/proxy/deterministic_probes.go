package proxy

import "context"

// deterministicProbesKey marks a request context whose concurrent probes all run out before a verdict is read.
// Where the proxy races probes (anyRisk, the checks beside an ordered-JSON stats attempt, the logfmt candidate
// probe), the first risky verdict normally cancels the others, so which of them reach VictoriaLogs depends on
// timing: against an answer as fast as a test stub's, a cancel can overtake a sibling not yet sent. A marked
// request waits for every probe it started and reads the verdicts in the probes' order, so its VictoriaLogs calls
// are the same on every run: every probe the request starts, as against a VictoriaLogs whose answers take longer
// than sending the siblings. The verdict is the same either way (risky when any probe is risky); a stats scan a
// verdict discards also runs to its end, so whatever it stores is stored on a marked request only. A marked request
// also reads and writes no remembered window verdict (coveredWindowProbe): each probe checks its own window, whatever
// a concurrent part of the request checked before it. Only test harnesses
// mark a request: the route parity harness (plan_route_parity_test.go) and the recorded Loki differentials
// (WithDeterministicProbes); nothing in the proxy does, and no client request can.
type deterministicProbesKey struct{}

// WithDeterministicProbes marks ctx with deterministicProbesKey, for a test harness outside this package that records
// a request's VictoriaLogs calls and replays them: its calls must not depend on which probe answers first.
func WithDeterministicProbes(ctx context.Context) context.Context {
	return context.WithValue(ctx, deterministicProbesKey{}, true)
}

// deterministicProbes reports whether ctx is marked with deterministicProbesKey.
func deterministicProbes(ctx context.Context) bool {
	marked, _ := ctx.Value(deterministicProbesKey{}).(bool)
	return marked
}
