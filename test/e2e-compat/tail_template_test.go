//go:build e2e

package e2e_compat

import (
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"
)

// A live tail whose query has a stage after a template that calls a function (VictoriaLogs' format pipe has no
// template functions) runs the stages on the proxy. This test pushes the same lines to Loki and VictoriaLogs, opens
// tails of such queries on Loki and on every proxy tail variant, and compares the history (the newest limit entries
// the stages keep, oldest first: timestamps, lines, stream labels and, with categorize-labels, metadata) and the
// live entries pushed after the tails open (the stages run on each).
func TestFeature_Tail_TemplatePipelineLikeLoki(t *testing.T) {
	now := time.Now()
	app := fmt.Sprintf("tail-template-%d", now.UnixNano())
	stream := map[string]string{"app": app, "env": "test"}
	base := now.Add(-5 * time.Minute)
	lines := make([]logLine, 40)
	for i := range lines {
		verb := "post"
		if i%4 == 0 {
			verb = "get"
		}
		lines[i] = logLine{Msg: fmt.Sprintf("%s /item/%02d status=%d", verb, i, 200+i%3), Level: "info"}
	}
	pushCustomToLoki(t, base, stream, lines)
	pushCustomToVL(t, base, stream, lines, []string{"app", "env"})
	selector := fmt.Sprintf(`{app=%q}`, app)
	deadline := time.Now().Add(60 * time.Second)
	for {
		end := time.Now()
		loki := tailHistoryLogCount(t, lokiURL, selector, base.Add(-time.Minute), end)
		proxy := tailHistoryLogCount(t, proxyURL, selector, base.Add(-time.Minute), end)
		if loki == len(lines) && proxy == len(lines) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stores not ready: Loki %d entries, proxy %d, want %d each", loki, proxy, len(lines))
		}
		time.Sleep(time.Second)
	}

	queries := []struct{ name, query string }{
		{"line filter after upper", selector + ` | line_format "{{ __line__ | upper }}" |= "GET"`},
		{"label filter after a function label_format", selector + ` | label_format verb="{{ __line__ | trunc 4 | trimAll \" \" }}" | verb="get"`},
		{"logfmt after the template", selector + ` | line_format "{{ __line__ | replace \"status=\" \"code=\" }}" | logfmt | code="201"`},
	}
	for _, categorize := range []bool{false, true} {
		for _, q := range queries {
			name := q.name
			if categorize {
				name += "/categorize-labels"
			}
			t.Run(name, func(t *testing.T) {
				params := url.Values{"query": {q.query}, "limit": {"4"}}
				lokiConn, lokiStatus := dialTailHistory(t, lokiURL, params, categorize)
				if lokiConn == nil {
					t.Fatalf("Loki refused the tail: %d", lokiStatus)
				}
				defer lokiConn.Close()
				lokiEntries := readTailEntries(lokiConn, 4, 2*time.Second, 20*time.Second)
				if len(lokiEntries) == 0 {
					t.Fatal("Loki sent no history")
				}
				for _, target := range tailHistoryTargets {
					conn, status := dialTailHistory(t, target.base, params, categorize)
					if status != lokiStatus {
						t.Errorf("%s: handshake %d, Loki %d", target.name, status, lokiStatus)
						continue
					}
					got := readTailEntries(conn, len(lokiEntries), 2*time.Second, 20*time.Second)
					_ = conn.Close()
					if fmt.Sprint(got) != fmt.Sprint(lokiEntries) {
						t.Errorf("%s: history %s\nLoki: %s", target.name, tailHistorySummary(got), tailHistorySummary(lokiEntries))
					}
				}
			})
		}
	}

	// Live entries go through the stages: a kept and a dropped line after the tails open.
	t.Run("live entries", func(t *testing.T) {
		params := url.Values{"query": {queries[0].query}, "limit": {"1"}}
		pumps := map[string]<-chan []tailHistoryEntry{}
		lokiConn, _ := dialTailHistory(t, lokiURL, params, false)
		if lokiConn == nil {
			t.Fatal("Loki refused the tail")
		}
		defer lokiConn.Close()
		pumps["loki"] = tailEntryPump(lokiConn)
		for _, target := range tailHistoryTargets {
			conn, _ := dialTailHistory(t, target.base, params, false)
			if conn == nil {
				t.Fatalf("%s refused the tail", target.name)
			}
			defer conn.Close()
			pumps[target.name] = tailEntryPump(conn)
		}
		for _, pump := range pumps {
			drainTailPump(pump, 1, 2*time.Second, 20*time.Second)
		}
		push := func(msg string) {
			at := time.Now()
			pushCustomToLoki(t, at, stream, []logLine{{Msg: msg, Level: "info"}})
			pushCustomToVL(t, at, stream, []logLine{{Msg: msg, Level: "info"}}, []string{"app", "env"})
		}
		subscribed := false
		for attempt := 0; attempt < 15 && !subscribed; attempt++ {
			push(fmt.Sprintf("get sentinel %d %s", attempt, app))
			for _, e := range drainTailPump(pumps["loki"], 1, 2*time.Second, 3*time.Second) {
				subscribed = subscribed || strings.Contains(e.line, "GET SENTINEL")
			}
		}
		if !subscribed {
			t.Fatal("Loki's tail never carried a sentinel line")
		}
		for name, pump := range pumps {
			if name != "loki" {
				drainTailPump(pump, 0, 2*time.Second, 5*time.Second)
			}
		}
		push("post live dropped " + app)
		push("get live kept " + app)
		want := strings.ToUpper("get live kept " + app)
		for name, pump := range pumps {
			var got []tailHistoryEntry
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
				got = append(got, drainTailPump(pump, 1, 3*time.Second, 5*time.Second)...)
				if strings.Contains(fmt.Sprint(got), want) {
					break
				}
			}
			got = append(got, drainTailPump(pump, 0, 2*time.Second, 5*time.Second)...)
			kept, dropped := 0, 0
			for _, e := range got {
				switch {
				case e.line == want:
					kept++
				case strings.Contains(strings.ToLower(e.line), "post live dropped"):
					dropped++
				}
			}
			if kept != 1 || dropped != 0 {
				t.Errorf("%s: live kept line seen %d times (want 1), dropped line %d times (want 0): %s", name, kept, dropped, tailHistorySummary(got))
			}
		}
	})
}
