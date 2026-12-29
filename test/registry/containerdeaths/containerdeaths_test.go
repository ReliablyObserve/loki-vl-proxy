package containerdeaths

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// testdata/loki-events.jsonl is Docker's own event stream of a real Loki 3.7.10 (Docker 29.5, restart: unless-stopped):
// killed twice at a 24 MiB limit and removed; started again under its name, aborted by itself (SIGABRT from inside, the
// exit status of a Go panic), restarted by Docker and stopped on request (SIGTERM, then SIGKILL after 10 s); recreated.
// After the first two kills `docker inspect` said running, exit code 0, not killed for memory.
func recorded(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile("testdata/loki-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// conformance: quality/ab-loki-process-deaths-recorded
func TestReadsARealLokiStream(t *testing.T) {
	got, err := Read(strings.NewReader(recorded(t)))
	if err != nil {
		t.Fatal(err)
	}
	want := []Death{
		{"2026-12-28T02:22:56.392046057Z", 137, true, "137, killed for memory"},
		{"2026-12-28T02:22:56.657829675Z", 137, true, "137, killed for memory"},
		{"2026-12-28T02:23:03.257901563Z", 2, false, "2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("deaths\n got %+v\nwant %+v", got, want)
	}
}

func TestReadsAnUnfinishedOrReorderedStream(t *testing.T) {
	lines := strings.SplitAfter(recorded(t), "\n")
	read := func(stream ...string) []Death {
		t.Helper()
		got, err := Read(strings.NewReader(strings.Join(stream, "")))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := read(lines[0], lines[2], lines[1], lines[3]); len(got) != 1 || !got[0].KilledForMemory {
		t.Errorf("a memory-kill event after the die event: %+v", got)
	}
	if got := read(lines[0], lines[1], lines[2][:40]); len(got) != 0 {
		t.Errorf("a half-written last line: %+v", got)
	}
	if got := read(); got == nil || len(got) != 0 {
		t.Errorf("an empty stream: %#v, want an empty list", got)
	}
}

func TestCommandAnswersOverJSON(t *testing.T) {
	var out bytes.Buffer
	if status := Run(strings.NewReader(recorded(t)), &out); status != 0 {
		t.Fatalf("status %d: %s", status, &out)
	}
	var answer struct {
		Deaths []Death `json:"deaths"`
		Text   string  `json:"text"`
	}
	if err := json.Unmarshal(out.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if len(answer.Deaths) != 3 || !strings.HasPrefix(answer.Text, "exit 137, killed for memory at 2026-12-28T02:22:56.392046057Z; ") {
		t.Errorf("answer %+v", answer)
	}
	for _, bad := range []string{"not json\n", `{"Action":"die","Actor":{"ID":"a","Attributes":{}}}` + "\n"} {
		out.Reset()
		if status := Run(strings.NewReader(bad), &out); status != 2 || !strings.HasPrefix(out.String(), "containerdeaths: event 1") {
			t.Errorf("%q: status %d, %s", bad, status, &out)
		}
	}
}
