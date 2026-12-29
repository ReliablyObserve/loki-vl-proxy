// Package containerdeaths reads how a container's process ended from Docker's event stream. A container's state cannot
// say it: once Docker has restarted the container, its exit code and memory-kill flag describe the new process.
package containerdeaths

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

// Death is one process of the container that ended without being asked to.
type Death struct {
	Time            string `json:"time"`
	ExitCode        int    `json:"exit_code"`
	KilledForMemory bool   `json:"killed_for_memory"`
	Text            string `json:"text"`
}

type event struct {
	Action string
	Actor  struct {
		ID         string
		Attributes map[string]string
	}
	TimeNano int64 `json:"timeNano"`
}

// life is what one container's current process has been through.
type life struct {
	oom, asked bool
	death      int // index of its death in the answer, -1 while it runs
}

// Read returns the deaths in a stream of `docker events --format '{{json .}}'` lines (start, die, oom and kill), in
// order. An end that follows a kill event was requested (docker stop, a recreated container) and is no death. A
// memory-kill event counts for the process it names on either side of its die event. A last line without its newline is
// still being written and is left out; any other line that does not parse is an error.
func Read(in io.Reader) ([]Death, error) {
	deaths := []Death{}
	lives := map[string]*life{}
	lines := bufio.NewReader(in)
	for n := 1; ; n++ {
		line, err := lines.ReadBytes('\n')
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var e event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil, fmt.Errorf("event %d: %w", n, err)
		}
		l := lives[e.Actor.ID]
		if l == nil || e.Action == "start" {
			l = &life{death: -1}
			lives[e.Actor.ID] = l
		}
		switch e.Action {
		case "kill":
			l.asked = true
		case "oom":
			l.oom = true
			if l.death >= 0 {
				deaths[l.death].KilledForMemory = true
			}
		case "die":
			if l.asked {
				continue
			}
			code, err := strconv.Atoi(e.Actor.Attributes["exitCode"])
			if err != nil {
				return nil, fmt.Errorf("event %d: exit code: %w", n, err)
			}
			l.death = len(deaths)
			deaths = append(deaths, Death{Time: time.Unix(0, e.TimeNano).UTC().Format(time.RFC3339Nano), ExitCode: code,
				KilledForMemory: l.oom})
		}
	}
	for i := range deaths {
		deaths[i].Text = strconv.Itoa(deaths[i].ExitCode)
		if deaths[i].KilledForMemory {
			deaths[i].Text += ", killed for memory"
		}
	}
	return deaths, nil
}

// Run writes the deaths in the event stream `in` to `out` as {"deaths": [...], "text": "..."}, the text naming each
// death. It returns the exit status: 0 for an answer, 2 for a stream it cannot read.
func Run(in io.Reader, out io.Writer) int {
	deaths, err := Read(in)
	if err != nil {
		_, _ = fmt.Fprintln(out, "containerdeaths:", err)
		return 2
	}
	texts := make([]string, len(deaths))
	for i, d := range deaths {
		texts[i] = "exit " + d.Text + " at " + d.Time
	}
	if err := json.NewEncoder(out).Encode(map[string]any{"deaths": deaths, "text": strings.Join(texts, "; ")}); err != nil {
		return 2
	}
	return 0
}
