package history

import (
	"fmt"
	"sort"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

const (
	acceptanceName = "acceptance.json"
	// acceptanceBy names the program that writes acceptance.json (bench/ab/history.py until this package replaced it).
	acceptanceBy = "test/perf/cmd/perfhistory"
	// prLimit caps the entries of all lists together in the body of a pull request, prListLimit the entries of one
	// list, and prLine the length of an entry in characters.
	prLimit, prListLimit, prLine = 50, 20, 300
)

func none(lines []string) []string {
	if len(lines) == 0 {
		return []string{"none"}
	}
	return lines
}

func more(n int) string { return fmt.Sprintf("… and %d more, see the job summary", n) }

// bullets is the first shown of rows as a list, one line each.
func bullets(rows []judge.Item, shown int, line func(judge.Item) string) []string {
	var out []string
	for _, r := range rows[:min(shown, len(rows))] {
		out = append(out, line(r))
	}
	if len(rows) > shown {
		out = append(out, more(len(rows)-shown))
	}
	return none(out)
}

func modeLine(i judge.Item) string {
	return fmt.Sprintf("- `%s` (%s) %s · %s · %s: %s", judge.Text(i, "set"), judge.KeyOf(i).Profile, judge.Text(i, "shape"), judge.Text(i, "range"),
		judge.Text(i, "mode"), judge.Text(i, "detail"))
}

func sectionLine(i judge.Item) string {
	text := fmt.Sprintf("- `%s` %s · %s: %s", judge.Text(i, "set"), judge.Text(i, "shape"), judge.Text(i, "range"), judge.Text(i, "detail"))
	if c := judge.Text(i, "commits"); c != "" {
		text += " (`" + c + "`)"
	}
	return text
}

// Markdown is the alerts as a report: whole for the job summary, or shortened for the body of a pull request.
func (a *Alerts) Markdown(short bool) string {
	listCap := func(rows []judge.Item) int {
		if short {
			return prListLimit
		}
		return len(rows)
	}
	left := prLimit
	// The sections share the limit in this order, whatever order they are shown in.
	shown := map[string]int{}
	for _, s := range []struct {
		name string
		rows []judge.Item
	}{{"regressions", a.Regressions}, {"ratchet", a.RatchetLost}, {"improvements", a.Improvements}, {"loki", a.LokiFailed}} {
		shown[s.name] = len(s.rows)
		if short {
			shown[s.name] = min(len(s.rows), left)
			left -= shown[s.name]
		}
	}
	section := func(name string, rows []judge.Item) []string {
		return bullets(rows, shown[name], func(i judge.Item) string {
			text := sectionLine(i)
			if r := []rune(text); short && len(r) > prLine {
				text = string(r[:prLine-1]) + "…"
			}
			return text
		})
	}
	var out []string
	put := func(lines ...string) { out = append(out, lines...) }
	if a.Over2xActive {
		put("## ⚠️ Above 2× Loki", "", "**"+judge.CountLine(a.Over2x)+".** Any shape × range slower than 2× Loki (cold, warm or "+
			"refresh) is a defect; the list is `bench/ab/history/"+judge.ListName+"`, kept by the weekly run: a row is "+
			"added after two consecutive full runs above 2× and removed after two within 2×.", "")
		for _, l := range []struct {
			title string
			rows  []judge.Item
		}{{"Added: above 2× on two consecutive runs", a.Over2xAdded},
			{"Above 2× once, not listed: added if the next run agrees (pending add; a warning)", a.Over2xNew},
			{"Removed: within 2× on two consecutive runs", a.Over2xRemoved},
			{"Within 2× once, removed if the next run agrees", a.Over2xPending}} {
			put(fmt.Sprintf("%s (%d):", l.title, len(l.rows)), "")
			put(append(bullets(l.rows, listCap(l.rows), modeLine), "")...)
		}
		put(a.notJudged()...)
		if a.Over2xProblem != "" {
			put("**"+a.Over2xProblem+"**", "")
		}
	}
	put("## Regressions", "")
	put(section("regressions", a.Regressions)...)
	if n := len(a.SlowerNotes); n > 0 {
		put("", "## Slower as the runner is", "", fmt.Sprintf("%d rows slower on two runs in a row without more calls or proxy CPU, and the other rows slowed down by a similar share. "+
			"If it holds for a third run, the profile is reported in one line. VictoriaLogs' own CPU is not recorded.", n))
		if short {
			put("", "The rows are in the job summary.")
		} else {
			put("")
			put(bullets(a.SlowerNotes, n, sectionLine)...)
		}
	}
	put("", "## Improvements", "")
	put(section("improvements", a.Improvements)...)
	put("", "## Ratchet", "", fmt.Sprintf("Lost (%d):", len(a.RatchetLost)), "")
	put(section("ratchet", a.RatchetLost)...)
	held := fmt.Sprintf("Held: %d rows (%d added by this run)", len(a.Ratchet), len(a.RatchetAdded))
	if a.RatchetUnmeasured > 0 {
		held += fmt.Sprintf("; %d not measured by this run (renamed or removed shapes or sets?)", a.RatchetUnmeasured)
	}
	put("", held+"; the list is `bench/ab/history/"+RatchetName+"`.")
	if a.RatchetProblem != "" {
		put("", "**"+a.RatchetProblem+"**")
	}
	put("")
	if a.AcceptanceActive {
		put(a.acceptanceSection(listCap, short)...)
	}
	put("## Loki failed (informational)", "", "Rows where Loki did not answer 200: their results are not compared and they do not fail the run.", "")
	put(section("loki", a.LokiFailed)...)
	return strings.Join(append(out, ""), "\n")
}

// notJudged names the profiles that did not run while the list holds rows of them.
func (a *Alerts) notJudged() []string {
	counts := map[string]int{}
	for _, i := range a.Over2xUnjudged {
		counts[judge.KeyOf(i).Profile]++
	}
	profiles := make([]string, 0, len(counts))
	for p := range counts {
		profiles = append(profiles, p)
	}
	sort.Strings(profiles)
	var out []string
	for _, p := range profiles {
		sets, last, current := 0, "", ""
		for _, s := range a.Over2xStale {
			if judge.Text(s, "profile") == p {
				sets, last, current = sets+1, max(last, judge.Text(s, "last")), max(current, judge.Text(s, "current"))
			}
		}
		out = append(out, fmt.Sprintf("**Not judged: %d listed %s rows. The %s profile did not run for %d sets (newest line %s, the sets' newest %s). A "+
			"listed row of a profile that did not run is neither removed nor tightened; the profile is judged again from its next line.**",
			counts[p], p, p, sets, last, current), "")
	}
	return out
}

func mark(ok bool) string {
	if ok {
		return "✅"
	}
	return "❌"
}

// acceptanceSection is the distribution with the owner's targets, its ratchet and the flagged rows.
func (a *Alerts) acceptanceSection(listCap func([]judge.Item) int, short bool) []string {
	out := []string{"## Acceptance versus Loki", "",
		"The owner's rule (2026-10-28): at most 2× Loki in the worst case; close to Loki in general; below Loki " +
			"for most queries. Rows both sides answered comparably this run, by " +
			fmt.Sprintf("`bench/ab/over2x.py` (below or above Loki beyond %.0f%% and %.0f ms). ", judge.Noise*100, judge.MinGap*1000) +
			fmt.Sprintf("A row is green below Loki or within the noise of it; the target is %g%% of rows green:", judge.GreenShare), "",
		fmt.Sprintf("| profile | mode | rows | below Loki | close | 1–2× | above 2× | green (below + close) | %g%% green | worst case ≤ 2× |", judge.GreenShare),
		"|---|---|--:|--:|--:|--:|--:|--:|---|---|"}
	put := func(lines ...string) { out = append(out, lines...) }
	for _, p := range judge.Profiles {
		for _, mode := range judge.Modes {
			c := a.Distribution[p][mode]
			if c.Rows == 0 {
				continue
			}
			put(fmt.Sprintf("| %s | %s | %d | %d (%.1f%%) | %d | %d | %d | %d (%.1f%%) | %s | %s |", p, mode, c.Rows, c.Below, c.ShareBelow(),
				c.Close, c.Between, c.Above, c.Green(), c.ShareGreen(), mark(c.ShareGreen() >= judge.GreenShare), mark(c.Above == 0)))
		}
	}
	put("", fmt.Sprintf("Ratchet (the rows comparable on both runs; a fall of the share below Loki beyond %g points and %d rows, or a rise of the rows "+
		"above 2× beyond %g points and %d rows, is a regression above):", judge.ShareNoisePP, judge.ShareNoiseRows, judge.OverNoisePP, judge.OverNoiseRows), "")
	for _, r := range a.DistributionRatchet {
		var modes []string
		for _, mode := range judge.Modes {
			if o, n := r.Old[mode], r.New[mode]; o.Rows > 0 && n.Rows > 0 {
				modes = append(modes, fmt.Sprintf("%s %.1f%% → %.1f%% below, %d → %d above 2× (%d rows)", mode, o.ShareBelow(), n.ShareBelow(), o.Above, n.Above, n.Rows))
			}
		}
		put(fmt.Sprintf("- %s against %s: %s", r.Profile, r.Run, strings.Join(modes, "; ")))
	}
	if len(a.DistributionRatchet) == 0 {
		put("- no earlier full run to compare with")
	}
	var with, without []judge.Item
	for _, i := range a.Between {
		if len(exceptions(i)) > 0 {
			with = append(with, i)
		} else {
			without = append(without, i)
		}
	}
	line := func(i judge.Item) string {
		text := modeLine(i)
		if e := exceptions(i); len(e) > 0 {
			text += " (exception: " + strings.Join(e, ", ") + ")"
		}
		if i["locked"] == true {
			text += " · locked"
		}
		return text
	}
	for _, l := range []struct {
		title string
		rows  []judge.Item
	}{{"Locked rows above their bound once (cold: a regression if the next run agrees)", a.LockedPending},
		{"Lost below-Loki: below Loki on the previous run, above it now (flagged, not failing)", a.LostBelow},
		{"1–2× Loki without an effort exception (flagged for review: below Loki is the target)", without},
		{"1–2× Loki with an effort exception (accepted up to the bound)", with}} {
		put("", fmt.Sprintf("%s (%d):", l.title, len(l.rows)), "")
		put(bullets(l.rows, listCap(l.rows), line)...)
	}
	put("", fmt.Sprintf("Ready to lock: every row within the bound on this run and the previous one (%d; lock with "+
		"`python3 bench/ab/over2x.py locks lock <id>` in a pull request):", len(a.Lockable)), "")
	var ready []string
	for n, id := range a.Lockable {
		if short && n == prListLimit {
			break // the count above says how many there are
		}
		ready = append(ready, "- `"+id+"`")
	}
	put(append(none(ready), "")...)
	if a.AcceptanceProblem != "" {
		put("**"+a.AcceptanceProblem+"**", "")
	}
	return out
}

func exceptions(i judge.Item) []string {
	l, _ := i["exception"].([]any)
	out := make([]string, 0, len(l))
	for _, v := range l {
		out = append(out, fmt.Sprint(v))
	}
	return out
}
