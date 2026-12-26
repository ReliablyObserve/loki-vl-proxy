// Package settlepatterns is the Go form of bench/ab/perf_matrix.py settle_pattern_history: the wait, outside the
// timed requests, for the work a selector's short window started in each proxy (the pattern state's build, then the
// history prewarm). It carries the proxy's metrics reader (bench/ab/reuse.py parse, delta and scrape) as far as the
// wait needs it, so a receipt holds the same counter changes the script's did.
//
// One difference from the script is intended: a proxy run with -patterns-full-range=false counts no history ahead
// (the prewarm is gated off and its counter never moves), so the history stage does not wait for it; it is skipped
// for that proxy. Every other behaviour is the script's, byte for byte, held by the recorded cases.
package settlepatterns

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

// Reference is the target the others are compared with; it is never waited for.
const Reference = "loki"

// Snapshot is a proxy's counters as the script's reuse.parse reads them.
type Snapshot map[string]float64

// Target is one proxy the wait covers. FullRange is false for a proxy run with -patterns-full-range=false.
type Target struct {
	Name      string
	URL       string
	FullRange bool
}

// Env is what the wait reads from outside: a proxy's snapshot (nil when its metrics cannot be read), a monotonic
// clock in seconds and a sleep.
type Env struct {
	Scrape func(url string) Snapshot
	Now    func() float64
	Sleep  func(seconds float64)
}

// Receipt is what the wait returns, in the script's shape.
type Receipt struct {
	Stage      string
	States     []Pair // in target order
	WaitS      float64
	SinceStart map[string]map[string]any
	// Line is what the script printed.
	Line string
}

// Pair is a target's name and state.
type Pair struct{ Name, State string }

// Value is the receipt as the script's dict, ready for pyjson.
func (r Receipt) Value() map[string]any {
	states := map[string]any{}
	for _, p := range r.States {
		states[p.Name] = p.State
	}
	since := map[string]any{}
	for k, v := range r.SinceStart {
		since[k] = v
	}
	return map[string]any{"stage": r.Stage, "states": states, "wait_s": r.WaitS, "since_start": since}
}

// Error is a failed wait: the script raised RuntimeError with this text.
type Error struct{ Msg string }

func (e *Error) Error() string { return e.Msg }

func fail(format string, a ...any) error { return &Error{Msg: fmt.Sprintf(format, a...)} }

// roundTo is Python's round(x, digits) for a float.
func roundTo(x float64, digits int) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return x
	}
	f, _ := strconv.ParseFloat(strconv.FormatFloat(x, 'f', digits, 64), 64)
	return f
}

// Settle waits as settle_pattern_history does. initial holds a target's counters before the selector's first
// request; a target absent from it is an error, an empty snapshot is not.
func Settle(targets []Target, initial map[string]Snapshot, stage string, timeout float64, env Env) (Receipt, error) {
	started := env.Now()
	var states []Pair
	work := map[string]map[string]any{}
	for _, t := range targets {
		if t.Name == Reference {
			continue
		}
		before, ok := initial[t.Name]
		if !ok || before == nil {
			return Receipt{}, fail("%s missing initial patterns counters", t.Name)
		}
		if stage == "history" && !t.FullRange {
			// Intended difference: no history is counted ahead without -patterns-full-range.
			states = append(states, Pair{t.Name, "skipped"})
			work[t.Name] = map[string]any{}
			continue
		}
		for {
			current := env.Scrape(t.URL)
			if current == nil {
				return Receipt{}, fail("%s missing patterns counters during %s", t.Name, stage)
			}
			changes := Delta(before, current)
			for key, value := range before {
				if strings.HasPrefix(key, "patterns_") && current[key] < value {
					return Receipt{}, fail("%s patterns counters reset during %s", t.Name, stage)
				}
			}
			for _, key := range []string{"patterns_state:build_failed", "patterns_history:prewarm_failed",
				"patterns_state:error", "patterns_history:error"} {
				if truthy(changes[key]) {
					return Receipt{}, fail("%s failed to prepare pattern history", t.Name)
				}
			}
			var state string
			switch {
			case truthy(changes["patterns_state:over_cap"]):
				state = "over_cap"
			case stage == "build" && (truthy(changes["patterns_state:read"]) || truthy(changes["patterns_state:built"])):
				state = "built"
			case stage == "history" && truthy(changes["patterns_history:prewarmed"]):
				state = "prewarmed"
			default:
				if env.Now()-started >= timeout {
					return Receipt{}, fail("%s timed out waiting for patterns %s", t.Name, stage)
				}
				env.Sleep(0.25)
				continue
			}
			states = append(states, Pair{t.Name, state})
			work[t.Name] = changes
			break
		}
	}
	last := map[string]string{}
	for _, p := range states {
		last[p.Name] = p.State
	}
	distinct := map[string]bool{}
	for _, state := range last {
		distinct[state] = true
	}
	if len(distinct) != 1 {
		return Receipt{}, fail("unmatched patterns %s: %s", stage, reprStates(states))
	}
	elapsed := roundTo(env.Now()-started, 3)
	r := Receipt{Stage: stage, States: states, WaitS: elapsed, SinceStart: work}
	r.Line = fmt.Sprintf("patterns %s after 1h: %s, waited %ss", stage, reprStates(states), pyjson.FloatRepr(elapsed))
	return r, nil
}

func truthy(v any) bool {
	f, ok := v.(float64)
	return ok && f != 0
}

// reprStates is Python's repr of the dict of states (a repeated name keeps its first place and its last value).
func reprStates(states []Pair) string {
	order, last := []string{}, map[string]string{}
	for _, p := range states {
		if _, seen := last[p.Name]; !seen {
			order = append(order, p.Name)
		}
		last[p.Name] = p.State
	}
	parts := make([]string, len(order))
	for i, n := range order {
		parts[i] = pyre.ReprString(n) + ": " + pyre.ReprString(last[n])
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

var (
	lineRe  = pyre.Pattern(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{(.*)\})?\s+(\S+)`)
	labelRe = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"`)
	pyFloat = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:_[0-9]+)*)?(?:\.(?:[0-9]+(?:_[0-9]+)*)?)?(?:[eE][+-]?[0-9]+(?:_[0-9]+)*)?$`)
)

// SplitLines is Python's str.splitlines(): the breaks are \n, \r (with a \n after it, one break), \v, \f, \x1c-\x1e,
// U+0085, U+2028 and U+2029. It scans bytes, which no multi-byte character shares with the ASCII breaks.
func SplitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		width := 0
		switch c := s[i]; {
		case c == '\r':
			width = 1
			if i+1 < len(s) && s[i+1] == '\n' {
				width = 2
			}
		case c == '\n', c == '\v', c == '\f', c >= 0x1c && c <= 0x1e:
			width = 1
		case c == 0xc2 && i+1 < len(s) && s[i+1] == 0x85:
			width = 2
		case c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9):
			width = 3
		}
		if width > 0 {
			out = append(out, s[start:i])
			start = i + width
			i += width - 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

// pyFloatValue is Python's float(s) for a token without white space; ok is false where Python raises.
func pyFloatValue(s string) (float64, bool) {
	var b strings.Builder
	for _, r := range s {
		switch {
		case r < 0x80:
			b.WriteRune(r)
		case unicode.Is(unicode.Nd, r):
			b.WriteByte(byte('0' + digitValue(r)))
		default:
			b.WriteRune(r)
		}
	}
	s = b.String()
	if strings.ContainsAny(s, "xX") {
		return 0, false
	}
	if strings.Contains(s, "_") {
		if !pyFloat.MatchString(s) {
			return 0, false
		}
		s = strings.ReplaceAll(s, "_", "")
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
			return f, true // an infinity, which the caller drops as Python's isfinite does
		}
		return 0, false
	}
	return f, true
}

// digitValue is the value of a Unicode decimal digit: they come in runs of ten starting at a zero.
func digitValue(r rune) int {
	start := r
	for unicode.Is(unicode.Nd, start-1) {
		start--
	}
	return int((r - start) % 10)
}

// Keys is the script's keys_of: the counters a sample feeds.
func Keys(name string, labels map[string]string) []string {
	switch name {
	case "loki_vl_proxy_internal_operation_total":
		op, outcome := labels["operation"], labels["outcome"]
		if op == "patterns_state" && in(outcome, "read", "build_started", "built", "build_failed", "over_cap", "error") {
			return []string{"patterns_state:" + outcome}
		}
		if op == "patterns_history" && in(outcome, "prewarmed", "prewarm_failed", "error") {
			return []string{"patterns_history:" + outcome}
		}
	case "loki_vl_proxy_backend_duration_seconds_count":
		return []string{"vl_calls", "vl_calls:" + labels["endpoint"]}
	case "loki_vl_proxy_backend_read_bytes_total":
		return []string{"vl_bytes"}
	case "loki_vl_proxy_cache_layer_requests_total":
		return []string{labels["layer"] + ":" + labels["tier"] + ":requests"}
	case "loki_vl_proxy_cache_layer_hits_total":
		return []string{labels["layer"] + ":" + labels["tier"] + ":hits"}
	case "process_cpu_seconds_total":
		return []string{"cpu_seconds"}
	case "process_resident_memory_bytes":
		return []string{"rss_bytes"}
	case "loki_vl_proxy_translations_total":
		return []string{"translations"}
	}
	return nil
}

func in(s string, set ...string) bool {
	for _, v := range set {
		if s == v {
			return true
		}
	}
	return false
}

var knownNames = []string{"loki_vl_proxy_internal_operation_total", "loki_vl_proxy_backend_duration_seconds_count",
	"loki_vl_proxy_backend_read_bytes_total", "loki_vl_proxy_cache_layer_requests_total",
	"loki_vl_proxy_cache_layer_hits_total", "process_cpu_seconds_total", "process_resident_memory_bytes",
	"loki_vl_proxy_translations_total"}

// knownName is whether a line starts with a name a counter is read from; any other line feeds none (the pattern
// reads the name greedily, so a longer name is no known one and the pattern decides that case).
func knownName(line string) bool {
	for _, n := range knownNames {
		if strings.HasPrefix(line, n) {
			return true
		}
	}
	return false
}

// Parse is the script's reuse.parse: the Prometheus text exposition as a snapshot.
func Parse(text string) Snapshot {
	out := Snapshot{}
	for _, line := range SplitLines(text) {
		if line == "" || strings.HasPrefix(line, "#") || !knownName(line) {
			continue
		}
		m := lineRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		value, ok := pyFloatValue(m[4])
		if !ok || math.IsNaN(value) || math.IsInf(value, 0) {
			continue
		}
		labels := map[string]string{}
		for _, l := range labelRe.FindAllStringSubmatch(m[3], -1) {
			labels[l[1]] = l[2]
		}
		for _, key := range Keys(m[1], labels) {
			out[key] += value
		}
	}
	return out
}

// Delta is the script's reuse.delta: the counter changes plus the absolute RSS samples of the two scrapes. The
// values are float64 and the sample counts int, as the script's are float and int.
func Delta(before, after Snapshot) map[string]any {
	out := map[string]any{}
	for k, v := range after {
		if k == "rss_bytes" || k == "cpu_seconds" {
			continue
		}
		if v-before[k] != 0 {
			out[k] = roundTo(v-before[k], 6)
		}
	}
	var rss []float64
	for _, p := range []struct {
		name string
		snap Snapshot
	}{{"before", before}, {"after", after}} {
		if value, ok := p.snap["rss_bytes"]; ok && !math.IsInf(value, 0) && !math.IsNaN(value) && value >= 0 {
			out["rss_"+p.name+"_bytes"] = value
			rss = append(rss, value)
		}
	}
	if len(rss) > 0 {
		out["rss_max_sampled_bytes"] = math.Max(rss[0], rss[len(rss)-1])
		out["rss_samples"] = len(rss)
	}
	var cpu []float64
	for _, s := range []Snapshot{before, after} {
		if v, ok := s["cpu_seconds"]; ok && !math.IsInf(v, 0) && !math.IsNaN(v) && v >= 0 {
			cpu = append(cpu, v)
		}
	}
	if len(cpu) > 0 {
		out["cpu_samples"] = len(cpu)
	}
	if len(cpu) == 2 && cpu[1] >= cpu[0] {
		out["cpu_seconds"] = roundTo(cpu[1]-cpu[0], 6)
	}
	return out
}

// Fetch is the script's reuse.scrape: a proxy's snapshot, or nil when its /metrics cannot be read.
func Fetch(client *http.Client, base string) Snapshot {
	resp, err := client.Get(strings.TrimRight(base, "/") + "/metrics")
	if err != nil {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return nil
	}
	return Parse(string([]rune(string(body))))
}

// RealEnv reads over HTTP, with the monotonic clock and real sleeps.
func RealEnv() Env {
	client := &http.Client{Timeout: 10 * time.Second}
	t0 := time.Now()
	return Env{
		Scrape: func(url string) Snapshot { return Fetch(client, url) },
		Now:    func() float64 { return time.Since(t0).Seconds() },
		Sleep:  func(s float64) { time.Sleep(time.Duration(s * float64(time.Second))) },
	}
}
