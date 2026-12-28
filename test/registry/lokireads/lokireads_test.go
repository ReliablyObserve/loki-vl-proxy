package lokireads

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func recorded(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The two answers are Loki's own to the A/B's count: from the process the seed was written to, with chunks in memory
// that storage already had, and from a new process without a write-ahead log.
//
// conformance: quality/ab-loki-reads-each-line-once
func TestReadsRealLokiCounts(t *testing.T) {
	twice, err := Read(bytes.NewReader(recorded(t, "seed-process.json")))
	if err != nil || twice != (Reads{Counted: 1101181, Lines: 1117048, Duplicates: 15867}) {
		t.Errorf("seed process read as %+v, %v", twice, err)
	}
	if err := twice.Problem(); err == nil || !strings.Contains(err.Error(), "holds 15867 of the 1101181 seeded lines twice") {
		t.Errorf("seed process: %v", err)
	}
	clean, err := Read(bytes.NewReader(recorded(t, "new-process.json")))
	if err != nil || clean.Problem() != nil || clean.Counted < 1e6 {
		t.Errorf("new process read as %+v, %v, %v", clean, err, clean.Problem())
	}
}

func answer(sample string, lines int) string {
	return `{"status":"success","data":{"result":[{"values":[[1,"` + sample + `"]]}],"stats":{"summary":{"totalLinesProcessed":` +
		strconv.Itoa(lines) + `}}}}`
}

func TestReadRefusesWhatIsNoReference(t *testing.T) {
	for in, want := range map[string]string{
		answer("0", 0): "counted no line",
		answer("5", 4): "processed 4 lines to count 5",
	} {
		reads, err := Read(strings.NewReader(in))
		if problem := reads.Problem(); err != nil || problem == nil || !strings.Contains(problem.Error(), want) {
			t.Errorf("%s: %v, %v, want %q", in, problem, err, want)
		}
	}
	for _, in := range []string{"", "[]", `{"status":"error"}`, `{"status":"success","data":{"result":[]}}`,
		answer("x", 1), answer("1.5", 1), answer("-1", 1)} {
		if got, err := Read(strings.NewReader(in)); err == nil {
			t.Errorf("%q was read as %+v", in, got)
		}
	}
}

// loki answers /metrics with each body in turn, then with the last one.
func loki(t *testing.T, bodies ...string) (url string, asked *int) {
	t.Helper()
	asked = new(int)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := min(*asked, len(bodies)-1)
		*asked++
		if r.URL.Path != "/metrics" || bodies[i] == "" {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, bodies[i])
	}))
	t.Cleanup(s.Close)
	return s.URL, asked
}

func metrics(chunks, queued string) string {
	return "# TYPE loki_ingester_memory_chunks gauge\nloki_ingester_memory_chunks " + chunks +
		"\nloki_ingester_flush_queue_length " + queued + "\n"
}

func TestWaitForAnEmptyIngester(t *testing.T) {
	url, asked := loki(t, "", metrics("21080", "26915"), metrics("0", "3"), metrics("7", "0"), metrics("0", "0"))
	if err := Wait(url, time.Minute, time.Millisecond); err != nil || *asked != 5 {
		t.Errorf("returned %v after %d answers, want nil after 5", err, *asked)
	}
	for body, want := range map[string]string{
		metrics("12", "4"): "12 chunks are in memory and 4 flushes wait",
		"other 1\n":        "did not answer /metrics",
	} {
		url, _ := loki(t, body)
		if err := Wait(url, 200*time.Millisecond, time.Millisecond); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", body, err, want)
		}
	}
}

func TestRun(t *testing.T) {
	empty, _ := loki(t, metrics("0", "0"))
	full, _ := loki(t, metrics("1", "0"))
	counts := func(body string) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if r.URL.Path != "/loki/api/v1/query_range" || r.Header.Get("X-Scope-OrgID") != "0" || q.Get("query") != "count" ||
				q.Get("start") != "1200" || q.Get("end") != "2400" || q.Get("step") != "600" {
				t.Errorf("asked %s", r.URL)
			}
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"wait", empty, "5"}, ""},
		{[]string{"wait", full, "0.1"}, "1 chunks are in memory"},
		{[]string{"wait", full, "x"}, "invalid syntax"},
		{[]string{"check", counts(answer("5", 5)), "count", "600", "2999"}, ""},
		{[]string{"check", counts(answer("5", 9)), "count", "600", "2999"}, "processed 9 lines to count 5"},
		{[]string{"check", counts("{"), "count", "600", "2999"}, "cannot be read"},
		{[]string{"check", empty, "count", "x", "2999"}, "invalid syntax"},
		{[]string{"check", empty, "count", "600", "x"}, "invalid syntax"},
		{[]string{"check", "http://127.0.0.1:1", "count", "600", "2999"}, "refused"},
		{nil, "want wait <url> <seconds> or check"},
	} {
		var out bytes.Buffer
		err := Run(c.args, &out)
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) {
			t.Errorf("%q: %v, want %q", c.args, err, c.want)
		}
	}
}
