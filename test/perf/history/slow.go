package history

import (
	"fmt"
	"sort"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// A warm time that stays slow for two runs is a regression only with a sign that it is not the runner: more calls to
// VictoriaLogs, more proxy CPU than the profile's rows in general, or a slowdown the profile's other rows do not share.
// Without one it is a note. Rows that stay slow for a third run together with their profile are one line for the profile,
// once: a lasting slowdown stays visible and no row is named for it. The runs do not record VictoriaLogs' own CPU,
// so a slower VictoriaLogs shows only against the other rows.
const (
	moreCalls   = 1.0  // calls more per ask
	cpuGap      = 0.05 // seconds of proxy CPU more per ask, and judge.Noise more than the rows in general
	moveMin     = 0.02 // seconds, warm or CPU, a row needs on the earlier run to count for the median move
	moveMinRows = 20   // rows in common a median move needs
	noWork      = "; no call or CPU data"
	likeRunner  = "looks like a slower runner"
	likeBackend = "looks like a slower VictoriaLogs path, not the runner"
)

// slowdown is a warm time slower than the runs before.
type slowdown struct {
	Detail, Since string
	Note          bool  // nothing but the runner explains it so far
	With          *Line // slow for three runs together with its profile: the line of the run it started from
}

// slow judges the warm time against the runs before; nil when it is not slower. Every status is 200.
func (c *comparison) slow() *slowdown {
	r, row, old := c.r, c.row, c.old
	speed := r.speed(c.prev, c.line)
	if slower(atSpeed(old.P50, speed), row.P50) && row.Verdict == "slower" && old.Verdict != "slower" {
		return &slowdown{Detail: "warm p50 " + secs(old.P50) + " → " + secs(row.P50) + ", and slower than the release in the same run" + speedNote(speed),
			Since: c.prev.Commit}
	}
	if s := c.heldForThreeRuns(); s != nil {
		return s
	}
	if !c.heldForTwoRuns() {
		return nil
	}
	s := &slowdown{Since: c.prev2.Commit, Detail: "warm p50 " + secs(c.old2.P50) + " → " + secs(old.P50) + " → " + secs(row.P50) +
		", held for two runs" + speedNote(r.speed(c.prev2, c.line))}
	reason, runner := c.signs(c.prev2, c.old2)
	s.Detail, s.Note = s.Detail+reason, runner
	return s
}

// heldForTwoRuns: slower than the run before both of them, in both. One run of noise is not a regression, and one
// whose first slow run was slower than the release was reported then.
func (c *comparison) heldForTwoRuns() bool {
	return c.old2 != nil && c.old2.Status == judge.OK && c.old.Verdict != "slower" &&
		slower(atSpeed(c.old2.P50, c.r.speed(c.prev2, c.prev)), c.old.P50) &&
		slower(atSpeed(c.old2.P50, c.r.speed(c.prev2, c.line)), c.row.P50)
}

// lastRun is the comparison of the run before; nil when its answer or the one it compares with was none.
func (c *comparison) lastRun() *comparison {
	if c.old2 == nil || c.old.Status != judge.OK || c.old2.Status != judge.OK {
		return nil
	}
	return c.r.comparisonOf(c.old, c.prev, c.hist[1:])
}

// heldForThreeRuns: the run before noted the slowdown, and this one is still slower than the run it started from.
func (c *comparison) heldForThreeRuns() *slowdown {
	last := c.lastRun()
	if len(c.hist) < 3 || last == nil {
		return nil
	}
	from := c.hist[2]
	if !slower(atSpeed(from.row.P50, c.r.speed(from.line, c.line)), c.row.P50) {
		return nil
	}
	if was := last.slow(); was == nil || !was.Note {
		return nil
	}
	reason, runner := c.signs(from.line, from.row)
	if runner {
		return &slowdown{With: from.line}
	}
	return &slowdown{Since: from.line.Commit, Detail: "warm p50 " + secs(from.row.P50) + " → " + secs(c.old2.P50) + " → " + secs(c.old.P50) +
		" → " + secs(c.row.P50) + ", held for three runs" + speedNote(c.r.speed(from.line, c.line)) + reason}
}

// slowProfile is the rows of a profile that stayed slow for three runs as the profile did.
type slowProfile struct {
	rows     int
	from, to *Line // of the row that comes first
	told     bool  // the run before had such rows already
}

// slowWithProfile counts a row towards its profile's line.
func (c *comparison) slowWithProfile(from *Line) {
	p := c.profile()
	if p.rows++; p.from == nil {
		p.from, p.to = from, c.line
	}
}

func (c *comparison) profile() *slowProfile {
	p := c.r.slowProfiles[c.line.Profile]
	if p == nil {
		p = &slowProfile{}
		c.r.slowProfiles[c.line.Profile] = p
	}
	return p
}

// told: the profile's line was due on the run before, so this run does not repeat it.
func (c *comparison) told() {
	if last := c.lastRun(); last != nil {
		if s := last.slow(); s != nil && s.With != nil {
			c.profile().told = true
		}
	}
}

// lasting adds the line of each profile that has been slow for three runs.
func (r *report) lasting() {
	for _, name := range judge.Profiles {
		p := r.slowProfiles[name]
		if p == nil || p.rows == 0 || p.told {
			continue
		}
		by, measured := r.move("warm", func(r *Row) *judge.Seconds { return r.P50 }, p.from, p.to)
		detail := fmt.Sprintf("profile %s is %.2f× slower for three runs", name, by)
		if by <= 1 {
			detail = fmt.Sprintf("profile %s takes %.2f× its time for three runs, and Loki's cold times fell more", name, by)
		}
		add(&r.Regressions, judge.Item{"set": "all sets", "shape": name + " warm", "range": "—", "kind": "slower-profile",
			"detail": detail + fmt.Sprintf(": the median of %d rows, %d of them slow in all three", measured, p.rows) + speedNote(r.speed(p.from, p.to)) +
				"; no more calls or proxy CPU than the profile in general",
			"commits": short(p.from.Commit) + ".." + short(p.to.Commit)})
	}
}

// signs is what the row did between two runs beside its time, and whether that leaves only the runner as the reason.
// What cannot be judged leaves nothing out: the slowdown stays a regression.
func (c *comparison) signs(line *Line, was *Row) (detail string, runner bool) {
	r, row := c.r, c.row
	if was.Calls == nil || row.Calls == nil || was.CPU == nil || row.CPU == nil {
		return noWork, false
	}
	detail = fmt.Sprintf("; calls %g → %g", was.Calls.V, row.Calls.V)
	if was.Bytes != nil && row.Bytes != nil {
		detail += fmt.Sprintf(", bytes %.0f → %.0f", was.Bytes.V, row.Bytes.V)
	}
	cpu := func(r *Row) *judge.Seconds { return r.CPU }
	warm := func(r *Row) *judge.Seconds { return r.P50 }
	usual, rows := r.move("cpu", cpu, line, c.line)
	detail += ", proxy CPU " + secs(was.CPU) + " → " + secs(row.CPU)
	if rows < moveMinRows {
		return detail + fmt.Sprintf("; only %d rows to compare the CPU with", rows), false
	}
	detail += fmt.Sprintf(" (all rows %.2f×)", usual)
	if row.Calls.V-was.Calls.V >= moreCalls {
		return detail + ": more calls", false
	}
	if at := was.CPU.V * usual; row.CPU.V > at*(1+judge.Noise) && row.CPU.V-at > cpuGap {
		return detail + ": more CPU", false
	}
	others, rows := r.move("warm", warm, line, c.line)
	if rows < moveMinRows {
		return detail + fmt.Sprintf("; only %d rows to compare the time with", rows), false
	}
	detail += fmt.Sprintf("; the profile's rows moved %.2f×, this one %.2f×: ", others, row.P50.V/was.P50.V)
	if judge.Slower(was.P50.V*others, row.P50.V) {
		return detail + likeBackend, false
	}
	return detail + likeRunner, true
}

// move is the median of new/old over the rows of the line's profile that two runs have in common, in all sets, and how
// many rows that is.
func (r *report) move(name string, of func(*Row) *judge.Seconds, old, new *Line) (float64, int) {
	k := moveKey{name, new.Profile, old.ID(), new.ID()}
	if m, ok := r.moves[k]; ok {
		return m.by, m.rows
	}
	was, ratios := map[rowKey]float64{}, []float64{}
	for _, id := range []RunID{k.Old, k.New} {
		for _, f := range r.h.Files {
			for _, l := range f.Lines {
				if l.Profile != k.Profile || l.ID() != id || !l.full(FullRanges(r.in.Spec, l.Set)) {
					continue
				}
				for i := range l.Rows {
					row := &l.Rows[i]
					v, at := of(row), rowKey{l.Set, row.Shape, row.Range}
					if row.Status != judge.OK || v == nil {
						continue
					}
					if id == k.Old {
						if v.V >= moveMin {
							was[at] = v.V
						}
					} else if before, ok := was[at]; ok {
						ratios = append(ratios, v.V/before)
					}
				}
			}
		}
	}
	m := medianMove{by: median(ratios), rows: len(ratios)}
	r.moves[k] = m
	return m.by, m.rows
}

type moveKey struct {
	Name, Profile string
	Old, New      RunID
}

type medianMove struct {
	by   float64
	rows int
}

// median of the values, 1 for none.
func median(v []float64) float64 {
	n := len(v)
	if n == 0 {
		return 1
	}
	sort.Float64s(v)
	if n%2 == 0 {
		return (v[n/2-1] + v[n/2]) / 2
	}
	return v[n/2]
}
