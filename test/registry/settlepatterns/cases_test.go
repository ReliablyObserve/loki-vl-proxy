package settlepatterns

import (
	"fmt"
	"math/rand"
	"strings"
)

// Case is one recorded wait: the arguments and the metrics each proxy answers with, in order (the last answer
// repeats; null is a proxy whose /metrics cannot be read).
type Case struct {
	Name    string               `json:"name"`
	Stage   string               `json:"stage"`
	Timeout float64              `json:"timeout"`
	Tick    float64              `json:"tick"`
	Targets [][2]string          `json:"targets"` // name, url
	Initial map[string]*string   `json:"initial"` // absent: the target has no initial counters
	Scrapes map[string][]*string `json:"scrapes"` // by url
}

func sp(s string) *string { return &s }

const (
	opLine = `loki_vl_proxy_internal_operation_total{operation="%s",outcome="%s"} %s` + "\n"
)

func op(operation, outcome, v string) string { return fmt.Sprintf(opLine, operation, outcome, v) }

var twoTargets = [][2]string{{"base", "http://a"}, {"pr", "http://b"}, {"loki", "http://l"}}

func both(initial, scrape string) (map[string]*string, map[string][]*string) {
	return map[string]*string{"base": sp(initial), "pr": sp(initial)},
		map[string][]*string{"http://a": {sp(scrape)}, "http://b": {sp(scrape)}}
}

// handCases are the cases the script's own tests and its docstring name, with the hostile ones next to them.
func handCases() []Case {
	var cs []Case
	add := func(c Case) {
		if c.Tick == 0 {
			c.Tick = 0.01
		}
		if c.Timeout == 0 && !strings.HasPrefix(c.Name, "timeout0") {
			c.Timeout = 120
		}
		if c.Targets == nil {
			c.Targets = twoTargets
		}
		cs = append(cs, c)
	}
	prew := op("patterns_history", "prewarmed", "1")
	built := op("patterns_state", "built", "1")
	for _, stage := range []string{"build", "history"} {
		i, s := both("", built+prew+op("patterns_state", "read", "1"))
		add(Case{Name: "ready at once " + stage, Stage: stage, Initial: i, Scrapes: s})
	}
	// an older selector's completed work is in initial and cannot satisfy the check
	old := op("patterns_history", "prewarmed", "1")
	add(Case{Name: "old prewarm then new", Stage: "history", Initial: map[string]*string{"base": sp(old), "pr": sp(old)},
		Scrapes: map[string][]*string{"http://a": {sp(old), sp(old), sp(old), sp(op("patterns_history", "prewarmed", "2"))},
			"http://b": {sp(old), sp(op("patterns_history", "prewarmed", "3"))}}})
	add(Case{Name: "old prewarm never repeats", Stage: "history", Timeout: 1, Tick: 0.25,
		Initial: map[string]*string{"base": sp(old), "pr": sp(old)},
		Scrapes: map[string][]*string{"http://a": {sp(old)}, "http://b": {sp(old)}}})
	// the exact timeout boundary
	for _, tick := range []float64{0.25, 0.1, 0.3} {
		add(Case{Name: fmt.Sprintf("timeout 3 tick %v", tick), Stage: "history", Timeout: 3, Tick: tick,
			Initial: map[string]*string{"base": sp(""), "pr": sp("")},
			Scrapes: map[string][]*string{"http://a": {sp("")}, "http://b": {sp(prew)}}})
	}
	add(Case{Name: "timeout0", Stage: "history", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp("")}, "http://b": {sp("")}}})
	add(Case{Name: "unknown stage times out", Stage: "settle", Timeout: 1, Tick: 0.4, Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(prew)}}})
	// failures
	for _, f := range [][3]string{{"state build_failed", "patterns_state", "build_failed"}, {"history prewarm_failed", "patterns_history", "prewarm_failed"},
		{"state error", "patterns_state", "error"}, {"history error", "patterns_history", "error"}} {
		i, s := both("", op(f[1], f[2], "1")+prew)
		add(Case{Name: "fails " + f[0], Stage: "history", Initial: i, Scrapes: s})
	}
	add(Case{Name: "scrape none first", Stage: "history", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {nil}, "http://b": {sp(prew)}}})
	add(Case{Name: "scrape none later", Stage: "build", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(""), sp(""), nil}, "http://b": {sp(built)}}})
	add(Case{Name: "no initial for pr", Stage: "history", Initial: map[string]*string{"base": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(prew)}}})
	add(Case{Name: "initial null", Stage: "history", Initial: map[string]*string{"base": nil, "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(prew)}}})
	add(Case{Name: "counter reset", Stage: "history", Initial: map[string]*string{"base": sp(op("patterns_state", "read", "5")), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(op("patterns_state", "read", "2") + prew)}, "http://b": {sp(prew)}}})
	add(Case{Name: "reset of a vanished counter", Stage: "history", Initial: map[string]*string{"base": sp(op("patterns_state", "read", "5")), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(prew)}}})
	// over_cap and mixed states
	cap := op("patterns_state", "over_cap", "1")
	i, s := both("", cap)
	add(Case{Name: "over cap both", Stage: "history", Initial: i, Scrapes: s})
	add(Case{Name: "over cap and prewarmed", Stage: "history", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(cap)}, "http://b": {sp(prew)}}})
	add(Case{Name: "over cap with error", Stage: "history", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(cap + op("patterns_state", "error", "1"))}, "http://b": {sp(cap)}}})
	add(Case{Name: "built vs over cap", Stage: "build", Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(built)}, "http://b": {sp(cap)}}})
	// targets
	add(Case{Name: "only the reference", Stage: "history", Targets: [][2]string{{"loki", "http://l"}}})
	add(Case{Name: "no targets", Stage: "build", Targets: [][2]string{}})
	add(Case{Name: "reference first, name with quote", Stage: "history",
		Targets: [][2]string{{"loki", "http://l"}, {"it's", "http://a"}, {`he said "x"`, "http://b"}},
		Initial: map[string]*string{"it's": sp(""), `he said "x"`: sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(cap)}}})
	add(Case{Name: "three builds", Stage: "history", Targets: [][2]string{{"main", "http://a"}, {"pr", "http://b"}, {"loki", "http://l"}, {"third", "http://c"}},
		Initial: map[string]*string{"main": sp(""), "pr": sp(""), "third": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(prew)}, "http://c": {sp(prew)}}})
	add(Case{Name: "same name twice", Stage: "history", Targets: [][2]string{{"pr", "http://a"}, {"pr", "http://b"}},
		Initial: map[string]*string{"pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp(prew)}, "http://b": {sp(cap)}}})
	// the whole counter set a receipt carries
	full := prew + built +
		`loki_vl_proxy_backend_duration_seconds_count{endpoint="query"} 7` + "\n" +
		`loki_vl_proxy_backend_duration_seconds_count{endpoint="stats_query_range"} 3` + "\n" +
		"loki_vl_proxy_backend_read_bytes_total 1234.5\n" +
		`loki_vl_proxy_cache_layer_requests_total{layer="loki",tier="l1_memory"} 9` + "\n" +
		`loki_vl_proxy_cache_layer_hits_total{layer="loki",tier="l1_memory"} 4` + "\n" +
		"process_cpu_seconds_total 12.3456789\nprocess_resident_memory_bytes 150000000\n" +
		"loki_vl_proxy_translations_total 2\n"
	base := "process_cpu_seconds_total 12.0000001\nprocess_resident_memory_bytes 100000000\nloki_vl_proxy_backend_read_bytes_total 0.1\n"
	i, s = both(base, full)
	add(Case{Name: "full counter set", Stage: "history", Initial: i, Scrapes: s})
	add(Case{Name: "cpu went down and rss negative", Stage: "history", Initial: map[string]*string{"base": sp("process_cpu_seconds_total 9\nprocess_resident_memory_bytes -5\n"), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp("process_cpu_seconds_total 1\nprocess_resident_memory_bytes 7\n" + prew)}, "http://b": {sp(prew)}}})
	add(Case{Name: "rounding of deltas", Stage: "history", Initial: map[string]*string{"base": sp("loki_vl_proxy_backend_read_bytes_total 0.1\n"), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": {sp("loki_vl_proxy_backend_read_bytes_total 0.30000000000000004\n" + prew)}, "http://b": {sp(prew)}}})
	// text the reader must read as Python did
	hostile := "# HELP x y\n\n   \nnot a metric\n" +
		"loki_vl_proxy_backend_read_bytes_total\t1_000\n" + // underscore digits, tab
		"loki_vl_proxy_backend_read_bytes_total\u00a02\n" + // no-break space
		"loki_vl_proxy_backend_read_bytes_total 0x10\n" + // hex: Python rejects
		"loki_vl_proxy_backend_read_bytes_total 1__0\n" +
		"loki_vl_proxy_backend_read_bytes_total _1\n" +
		"loki_vl_proxy_backend_read_bytes_total 1_\n" +
		"loki_vl_proxy_backend_read_bytes_total \u0661\u0662\n" + // Arabic-Indic digits
		"loki_vl_proxy_backend_read_bytes_total 1e999\nloki_vl_proxy_backend_read_bytes_total nan\nloki_vl_proxy_backend_read_bytes_total -Inf\n" +
		"loki_vl_proxy_backend_read_bytes_total .5\nloki_vl_proxy_backend_read_bytes_total 5.\nloki_vl_proxy_backend_read_bytes_total 1e\n" +
		"loki_vl_proxy_backend_read_bytes_total +3 1700000000\n" + // a timestamp after the value
		"loki_vl_proxy_backend_read_bytes_total 1_0.5_5e1_0\n" +
		`loki_vl_proxy_backend_duration_seconds_count{endpoint="a\"b",endpoint="dup"} 1` + "\n" +
		`loki_vl_proxy_backend_duration_seconds_count{endpoint="x}y"} 2` + "\n" +
		"loki_vl_proxy_backend_duration_seconds_count{endpoint=\"line\u2028split\"} 4\n" +
		"loki_vl_proxy_backend_duration_seconds_count{endpoint=\"cr\r\nlf\"} 5\r\n" +
		"\x0bloki_vl_proxy_backend_read_bytes_total 6\x1c" + "process_resident_memory_bytes 8\x85" +
		"Loki_vl_proxy_translations_total 9\n_x:y 1\n:z 2\n9bad 3\n"
	i, s = both("", hostile+prew)
	add(Case{Name: "hostile metrics text", Stage: "history", Initial: i, Scrapes: s})
	add(Case{Name: "hostile metrics as initial", Stage: "history", Initial: map[string]*string{"base": sp(hostile), "pr": sp(hostile)},
		Scrapes: map[string][]*string{"http://a": {sp(hostile + prew)}, "http://b": {sp(hostile + prew)}}})
	// a long wait: many polls
	add(Case{Name: "many polls", Stage: "history", Timeout: 120, Tick: 0.001, Initial: map[string]*string{"base": sp(""), "pr": sp("")},
		Scrapes: map[string][]*string{"http://a": append(repeatNil(sp(""), 200), sp(prew)), "http://b": {sp(prew)}}})
	return cs
}

func repeatNil(v *string, n int) []*string {
	out := make([]*string, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// randomCases are generated from a fixed seed: counters that grow in random steps over random polls, rendered
// with hostile spellings, to meet the success, failure, timeout and mismatch paths together.
func randomCases(n int) []Case {
	rng := rand.New(rand.NewSource(20261223))
	type metric struct{ name, labels string }
	pool := []metric{
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="read"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="built"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="build_started"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="over_cap"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="build_failed"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_state",outcome="error"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_history",outcome="prewarmed"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_history",outcome="prewarm_failed"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="patterns_history",outcome="error"}`},
		{"loki_vl_proxy_internal_operation_total", `{operation="other",outcome="read"}`},
		{"loki_vl_proxy_backend_duration_seconds_count", `{endpoint="query"}`},
		{"loki_vl_proxy_backend_duration_seconds_count", `{endpoint="hits"}`},
		{"loki_vl_proxy_backend_read_bytes_total", ``},
		{"loki_vl_proxy_cache_layer_requests_total", `{layer="vl",tier="l2_disk"}`},
		{"loki_vl_proxy_cache_layer_hits_total", `{layer="vl",tier="l2_disk"}`},
		{"loki_vl_proxy_translations_total", ``},
		{"process_cpu_seconds_total", ``},
		{"process_resident_memory_bytes", ``},
	}
	seps := []string{" ", "  ", "\t", "\u00a0", " \u3000"}
	number := func() string {
		switch rng.Intn(8) {
		case 0:
			return fmt.Sprintf("%d", rng.Intn(5))
		case 1:
			return fmt.Sprintf("%.*f", rng.Intn(9), rng.Float64()*10)
		case 2:
			return fmt.Sprintf("%g", rng.Float64()*1e9)
		case 3:
			return fmt.Sprintf("%d", rng.Int63n(1<<40))
		case 4:
			return fmt.Sprintf("%de%d", rng.Intn(9)+1, rng.Intn(12))
		default:
			return fmt.Sprintf("%d", rng.Intn(3))
		}
	}
	render := func(vals map[int]string) string {
		var b strings.Builder
		order := rng.Perm(len(pool))
		for _, k := range order {
			v, ok := vals[k]
			if !ok {
				continue
			}
			if rng.Intn(15) == 0 {
				b.WriteString("# TYPE " + pool[k].name + " counter\n")
			}
			b.WriteString(pool[k].name + pool[k].labels + seps[rng.Intn(len(seps))] + v)
			if rng.Intn(10) == 0 {
				b.WriteString(" 1700000000000")
			}
			b.WriteString([]string{"\n", "\n", "\r\n", "\n\n"}[rng.Intn(4)])
		}
		return b.String()
	}
	var cs []Case
	for c := 0; c < n; c++ {
		stage := []string{"build", "history", "history", "build", "history", "build", "history", "other"}[rng.Intn(8)]
		names := []string{"base", "pr"}
		if rng.Intn(6) == 0 {
			names = append(names, "third")
		}
		targets := [][2]string{}
		for i, name := range names {
			targets = append(targets, [2]string{name, fmt.Sprintf("http://t%d", i)})
		}
		if p := rng.Intn(3); p == 0 {
			targets = append([][2]string{{"loki", "http://l"}}, targets...)
		} else if p == 1 {
			targets = append(targets, [2]string{"loki", "http://l"})
		}
		cs2 := Case{Name: fmt.Sprintf("random %03d %s", c, stage), Stage: stage, Targets: targets,
			Timeout: []float64{0, 0.5, 1, 3, 120, 120, 120, 120}[rng.Intn(8)], Tick: []float64{0.01, 0.1, 0.25, 0.3}[rng.Intn(4)],
			Initial: map[string]*string{}, Scrapes: map[string][]*string{}}
		for ti, tg := range targets {
			if tg[0] == "loki" {
				continue
			}
			vals := map[int]string{}
			cur := map[int]float64{}
			for k := range pool {
				if rng.Intn(3) == 0 {
					x := float64(rng.Intn(4))
					cur[k] = x
					vals[k] = fmt.Sprintf("%g", x)
				}
			}
			if rng.Intn(40) != 0 {
				text := render(vals)
				if rng.Intn(40) == 0 {
					cs2.Initial[tg[0]] = nil
				} else {
					cs2.Initial[tg[0]] = &text
				}
			}
			steps := 1 + rng.Intn(5)
			var seq []*string
			for s := 0; s < steps; s++ {
				if rng.Intn(60) == 0 {
					seq = append(seq, nil)
					continue
				}
				nv := map[int]string{}
				for k := range pool {
					x, had := cur[k]
					bad := k == 4 || k == 5 || k == 7 || k == 8 || k == 3
					switch {
					case bad && rng.Intn(20) != 0:
						if had {
							nv[k] = fmt.Sprintf("%g", x)
						}
						continue
					case rng.Intn(40) == 0 && had:
						x -= float64(rng.Intn(2)) // a reset sometimes
						cur[k] = x
					case rng.Intn(3) == 0:
						x += float64(rng.Intn(3))
						cur[k] = x
						had = true
					}
					if had {
						if rng.Intn(20) == 0 {
							nv[k] = number()
						} else {
							nv[k] = fmt.Sprintf("%g", x)
						}
					}
				}
				// the counter the stage waits for, so some cases end in success
				if rng.Intn(10) != 0 && s == steps-1 {
					goal := 6
					if stage == "build" {
						goal = 0
					}
					cur[goal] += 1
					nv[goal] = fmt.Sprintf("%g", cur[goal])
				}
				t := render(nv)
				seq = append(seq, &t)
			}
			cs2.Scrapes[tg[1]] = seq
			_ = ti
		}
		cs = append(cs, cs2)
	}
	return cs
}
