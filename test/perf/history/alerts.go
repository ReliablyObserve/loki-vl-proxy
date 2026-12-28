package history

import (
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// The runner's speed between two runs is read from Loki's computed cold times: only those of at least speedMin
// seconds count, and two runs with fewer than speedMinRows of them in common keep the factor 1.
const (
	speedMinRows = 20
	speedMin     = 0.05
)

// Inputs is what the alerts read beside the history.
type Inputs struct {
	Spec *judge.Spec
	// Bounds is the registry's perf: blocks; BoundsProblem is why there are none.
	Bounds        *judge.Bounds
	BoundsProblem string
	// Sets limits the comparison to the sets a run just wrote. Nil is all of them; empty is none (a run that wrote no set).
	Sets []string
	Warn io.Writer
}

// Against is the distribution of the rows two runs have in common.
type Against struct {
	Profile, Run string
	Old, New     judge.Distribution
}

// Alerts is what changed between each set's newest line and the full measurements before it: transitions, never the
// state many rows are already in.
type Alerts struct {
	Regressions, Improvements, RatchetLost, LokiFailed []judge.Item
	SlowerNotes                                        []judge.Item // slower for two runs as the runner is; no regression

	Ratchet, RatchetAdded []judge.Item
	RatchetUnmeasured     int // held rows whose set was measured, or no longer exists, but whose shape and range were not
	RatchetProblem        string

	Over2x                                               []judge.Item // the list as the run leaves it
	Over2xNew, Over2xAdded, Over2xRemoved, Over2xPending []judge.Item
	Over2xStale, Over2xUnjudged                          []judge.Item
	Over2xActive                                         bool
	Over2xProblem                                        string
	LockedPending, LostBelow, Between                    []judge.Item
	Lockable                                             []string
	AcceptanceActive                                     bool
	AcceptanceProblem                                    string
	Distribution                                         map[string]judge.Distribution // by profile
	DistributionRatchet                                  []Against
	Commits                                              map[string]string // set -> the commits compared
}

type bandKey struct {
	Profile, Set string
	Key
	Mode string
}

type banded struct {
	Band  judge.Band
	Proxy *judge.Seconds
}

// report is one run of the comparison.
type report struct {
	Alerts
	h        *History
	in       Inputs
	firstAsk map[[2]string]bool
	listed   map[judge.Key]judge.Item
	colds    map[string]map[RunID]map[rowKey]float64
	speeds   map[string]map[[2]RunID]float64
	moves    map[moveKey]medianMove
	items    map[string]*itemCount
	// by profile
	slowProfiles map[string]*slowProfile
	cur          map[bandKey]banded
	prev         map[bandKey]banded
	week         map[bandKey]banded
}

type itemCount struct{ within, above int }

// Compare is the alerts of a history. It writes nothing.
func (h *History) Compare(in Inputs) (*Alerts, error) {
	r := &report{h: h, in: in, firstAsk: in.Spec.FirstAsk(), colds: map[string]map[RunID]map[rowKey]float64{},
		speeds: map[string]map[[2]RunID]float64{}, items: map[string]*itemCount{}, moves: map[moveKey]medianMove{}, slowProfiles: map[string]*slowProfile{},
		cur: map[bandKey]banded{}, prev: map[bandKey]banded{}, week: map[bandKey]banded{}}
	r.Commits = map[string]string{}
	r.AcceptanceProblem = in.BoundsProblem
	// Active once the registry carries perf: blocks for the shapes measured.
	r.AcceptanceActive = in.Bounds.Active()
	held, err := r.kept()
	if err != nil {
		return nil, err
	}
	r.lokiColds()
	stale := r.staleProfiles()
	for _, k := range r.sortedList() {
		if stale[[2]string{k.Set, k.Profile}] {
			r.Over2xUnjudged = append(r.Over2xUnjudged, r.listed[k])
		}
	}

	measured, looked, commit := map[rowKey]bool{}, map[string]bool{}, ""
	for _, f := range h.Files {
		cur := f.Newest()
		want := r.wanted(cur.Set)
		if want == nil || !cur.full(want) {
			continue
		}
		looked[cur.Set] = true
		var older []*Line // the full lines before it measured against the same Loki, newest first
		for i := len(f.Lines) - 2; i >= 0; i-- {
			if f.Lines[i].full(want) && f.Lines[i].LokiReference == cur.LokiReference {
				older = append(older, f.Lines[i])
			}
		}
		if commit == "" {
			commit = short(cur.Commit)
		}
		r.bands(r.cur, cur)
		if len(older) > 0 {
			r.Commits[cur.Set] = short(older[0].Commit) + ".." + short(cur.Commit)
			r.bands(r.prev, older[0])
		}
		for _, l := range older {
			if daysBetween(l.Date, cur.Date) >= 7 {
				r.bands(r.week, l)
				break
			}
		}
		for i := range cur.Rows {
			c := r.compare(&cur.Rows[i], cur, older)
			measured[rowKey{cur.Set, c.row.Shape, c.row.Range}] = true
			c.transitions()
			if r.Over2xActive && r.Over2xProblem == "" && !stale[[2]string{cur.Set, cur.Profile}] {
				c.over2x()
			}
			c.acceptance()
			c.ratchet(held)
		}
	}
	r.lasting()
	for _, l := range [][]judge.Item{r.Regressions, r.SlowerNotes, r.Improvements, r.RatchetLost, r.LokiFailed} {
		sortAlerts(l, "kind")
	}
	for _, l := range [][]judge.Item{r.Over2xNew, r.Over2xAdded, r.Over2xRemoved, r.Over2xPending} {
		sort.SliceStable(l, func(i, j int) bool { return judge.KeyOf(l[i]).Less(judge.KeyOf(l[j])) })
	}
	if r.AcceptanceActive {
		r.ready(looked)
	}
	r.distributions(commit)
	sortAlerts(r.Regressions, "kind")
	for _, l := range [][]judge.Item{r.LockedPending, r.LostBelow, r.Between} {
		sortAlerts(l, "mode")
	}
	r.Ratchet = nil
	for k, i := range held {
		r.Ratchet = append(r.Ratchet, i)
		if !measured[k] && (looked[k.Set] || in.Sets == nil && !r.known(k.Set)) {
			r.RatchetUnmeasured++
		}
	}
	r.Ratchet = append(r.Ratchet, r.RatchetAdded...)
	sortByRow(r.Ratchet)
	for _, i := range r.Over2xRemoved {
		delete(r.listed, judge.KeyOf(i))
	}
	for _, k := range r.sortedList() {
		r.Over2x = append(r.Over2x, r.listed[k])
	}
	return &r.Alerts, nil
}

// kept reads what the runs before left: the rows the ratchet holds, returned, and the list of rows above 2× Loki.
func (r *report) kept() (map[rowKey]judge.Item, error) {
	entries, problem, err := readRatchet(r.h.Dir, r.in.Warn)
	if err != nil {
		return nil, err
	}
	r.RatchetProblem = problem
	held := map[rowKey]judge.Item{}
	for _, e := range entries {
		held[rowKeyOf(e)] = e
	}
	// Without the list there is nothing to keep and nothing to compare with.
	path := filepath.Join(r.h.Dir, judge.ListName)
	if r.Over2xActive, err = exists(path); err != nil {
		return nil, err
	}
	if r.listed, err = judge.ReadList(path); err != nil {
		r.listed = map[judge.Key]judge.Item{}
		r.Over2xProblem = fmt.Sprintf("%s cannot be read (%v); it is left alone this run", judge.ListName, err)
	}
	return held, nil
}

func (r *report) known(set string) bool { _, ok := r.in.Spec.Sets[set]; return ok }

// wanted is the ranges of a set the comparison looks at, nil for one it does not.
func (r *report) wanted(set string) []string {
	if r.in.Sets != nil && !slices.Contains(r.in.Sets, set) {
		return nil
	}
	return FullRanges(r.in.Spec, set)
}

func (r *report) sortedList() []judge.Key {
	out := make([]judge.Key, 0, len(r.listed))
	for k := range r.listed {
		out = append(out, k)
	}
	// By name throughout, the modes too: the order the list has had in the JSON from the start.
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		return slices.Compare([]string{a.Profile, a.Set, a.Shape, a.Range, a.Mode}, []string{b.Profile, b.Set, b.Shape, b.Range, b.Mode}) < 0
	})
	return out
}

func sortAlerts(l []judge.Item, last string) {
	rank := func(i judge.Item) string {
		if last == "mode" {
			return fmt.Sprint(slices.Index(judge.Modes, judge.Text(i, last)))
		}
		return judge.Text(i, last)
	}
	sort.SliceStable(l, func(i, j int) bool {
		a, b := rowKeyOf(l[i]), rowKeyOf(l[j])
		if a != b {
			return a.less(b)
		}
		return rank(l[i]) < rank(l[j])
	})
}

// staleProfiles: a profile whose newest full line is older than another profile's of the set, or has no row of a build
// that ran the profile's setting. Nothing in its frozen lines is judged again run after run.
func (r *report) staleProfiles() map[[2]string]bool {
	type state struct {
		line *Line
		lfl  bool
	}
	found, newest := map[[2]string]state{}, map[string]*Line{}
	var order [][2]string
	for _, f := range r.h.Files {
		last := f.Newest()
		want := r.wanted(last.Set)
		for i := len(f.Lines) - 1; i >= 0 && len(want) > 0; i-- {
			l := f.Lines[i]
			if !l.full(want) {
				continue
			}
			k := [2]string{last.Set, last.Profile}
			found[k] = state{l, slices.ContainsFunc(l.Rows, func(row Row) bool { return row.likeForLike() })}
			order = append(order, k)
			break
		}
	}
	for _, k := range order {
		// By run, not by date: the profiles of one run share a stamp, two runs of one day do not.
		if l := found[k].line; newest[k[0]] == nil || l.Stamp() > newest[k[0]].Stamp() {
			newest[k[0]] = l
		}
	}
	sort.Slice(order, func(i, j int) bool { return slices.Compare(order[i][:], order[j][:]) < 0 })
	stale := map[[2]string]bool{}
	for _, k := range order {
		s, last := found[k], newest[k[0]]
		if s.lfl && s.line.Stamp() >= last.Stamp() {
			continue
		}
		why := "did not run"
		if !s.lfl {
			why = "no like-for-like row"
		}
		stale[k] = true
		r.Over2xStale = append(r.Over2xStale, judge.Item{"set": k[0], "profile": k[1], "last": s.line.Date, "current": last.Date, "why": why})
	}
	return stale
}

// lokiColds collects the cold times Loki computed itself, per profile and run, for speed.
func (r *report) lokiColds() {
	for _, f := range r.h.Files {
		for _, l := range f.Lines {
			if !l.full(FullRanges(r.in.Spec, l.Set)) {
				continue
			}
			runs := r.colds[l.Profile]
			if runs == nil {
				runs = map[RunID]map[rowKey]float64{}
				r.colds[l.Profile] = runs
			}
			if runs[l.ID()] == nil {
				runs[l.ID()] = map[rowKey]float64{}
			}
			for i := range l.Rows {
				row := &l.Rows[i]
				if row.LokiStatus == judge.OK && !row.coldServed() && row.LokiCold != nil && row.LokiCold.V >= speedMin {
					runs[l.ID()][rowKey{l.Set, row.Shape, row.Range}] = row.LokiCold.V
				}
			}
		}
	}
}

// speed is how much slower the runner of one line is than the runner of an earlier one of the same profile: the median
// move of the cold times Loki computed in both runs. Loki's version and the seeded data are the same from run to run,
// so a move of all of Loki's times together is the machine, which moves the proxy's times as much.
func (r *report) speed(old, new *Line) float64 {
	k := [2]RunID{old.ID(), new.ID()}
	if v, ok := r.speeds[new.Profile][k]; ok {
		return v
	}
	a, b := r.colds[new.Profile][k[0]], r.colds[new.Profile][k[1]]
	var ratios []float64
	for row, was := range a {
		if is, ok := b[row]; ok {
			ratios = append(ratios, is/was)
		}
	}
	v := 1.0
	if len(ratios) >= speedMinRows {
		v = median(ratios)
	}
	if r.speeds[new.Profile] == nil {
		r.speeds[new.Profile] = map[[2]RunID]float64{}
	}
	r.speeds[new.Profile][k] = v
	return v
}

// atSpeed is an earlier line's time at the runner speed of a later line.
func atSpeed(s *judge.Seconds, factor float64) *judge.Seconds {
	if s == nil {
		return nil
	}
	return &judge.Seconds{V: s.V * factor}
}

func speedNote(factor float64) string {
	if d := factor - 1; d > 0.05 || d < -0.05 {
		return fmt.Sprintf("; the runner %.2f× by Loki's cold times", factor)
	}
	return ""
}

// comparison is one row of a newest line with the rows of the full lines before it.
type comparison struct {
	r         *report
	line      *Line
	row       *Row
	hist      []earlier // every full line before it that has the row, newest first
	old, old2 *Row      // the first two of them
	prev      *Line
	prev2     *Line
}

type earlier struct {
	line *Line
	row  *Row
}

func (r *report) compare(row *Row, line *Line, older []*Line) *comparison {
	var hist []earlier
	for _, l := range older {
		if was := l.Row(row.Key); was != nil {
			hist = append(hist, earlier{l, was})
		}
	}
	return r.comparisonOf(row, line, hist)
}

func (r *report) comparisonOf(row *Row, line *Line, hist []earlier) *comparison {
	c := &comparison{r: r, line: line, row: row, hist: hist}
	if len(c.hist) > 0 {
		c.prev, c.old = c.hist[0].line, c.hist[0].row
	}
	if len(c.hist) > 1 {
		c.prev2, c.old2 = c.hist[1].line, c.hist[1].row
	}
	return c
}

// alert names a row, what happened and the commits it happened between.
func (c *comparison) alert(kind, detail, since string) judge.Item {
	return judge.Item{"set": c.line.Set, "shape": c.row.Shape, "range": c.row.Range, "kind": kind, "detail": detail,
		"commits": short(since) + ".." + short(c.line.Commit)}
}

func add(list *[]judge.Item, i judge.Item) { *list = append(*list, i) }

// transitions is what changed against the lines before: a result, a status, a warm time.
func (c *comparison) transitions() {
	r, row, old := c.r, c.row, c.old
	if row.LokiStatus.Given && row.LokiStatus != judge.OK && !row.failsLikeLoki() {
		add(&r.LokiFailed, judge.Item{"set": c.line.Set, "shape": row.Shape, "range": row.Range, "kind": "loki",
			"detail": fmt.Sprintf("Loki status %s, proxy status %s; the result is not compared", row.LokiStatus.Text, orNone(row.Status))})
	}
	if old == nil {
		return
	}
	since := c.prev.Commit
	// A result is compared only when Loki answered on both lines.
	if row.likeForLike() && old.likeForLike() && old.LokiStatus == judge.OK && row.LokiStatus == judge.OK {
		if same(old.Parity) && row.Parity == "differs" {
			add(&r.Regressions, c.alert("result", "result vs Loki: same → differs", since))
		} else if old.Parity == "differs" && same(row.Parity) {
			add(&r.Improvements, c.alert("result", "result vs Loki: differs → same", since))
		}
	}
	switch {
	case old.Status == judge.OK && row.Status != judge.OK:
		if !row.failsLikeLoki() {
			add(&r.Regressions, c.alert("status", "status 200 → "+orNone(row.Status), since))
		}
	case old.Status.Given && old.Status != judge.OK && row.Status == judge.OK:
		// Not while Loki still gives that error: the proxy now answers where Loki does not.
		if row.LokiStatus != old.Status {
			add(&r.Improvements, c.alert("status", "status "+old.Status.Text+" → 200", since))
		}
	case old.Status == judge.OK && row.Status == judge.OK:
		c.warm()
	}
}

// warm compares the warm times, an earlier one at the newer run's runner speed.
func (c *comparison) warm() {
	r, row, old := c.r, c.row, c.old
	speed := r.speed(c.prev, c.line)
	s := c.slow()
	c.told()
	if faster(atSpeed(old.P50, speed), row.P50) {
		add(&r.Improvements, c.alert("faster", "warm p50 "+secs(old.P50)+" → "+secs(row.P50)+speedNote(speed), c.prev.Commit))
		s = c.heldForThreeRuns() // faster than the last run, and still slower than the run it started from
	}
	switch {
	case s == nil:
	case s.With != nil:
		c.slowWithProfile(s.With)
	case s.Note:
		add(&r.SlowerNotes, c.alert("slower", s.Detail, s.Since))
	default:
		add(&r.Regressions, c.alert("slower", s.Detail, s.Since))
	}
}

// ratchet: a held row that is no longer as good as Loki is lost, one that became as good is added.
func (c *comparison) ratchet(held map[rowKey]judge.Item) {
	r, row := c.r, c.row
	// A Loki recreated on the seeded data reads the store: its cold times are no reference for the ratchet.
	if !row.likeForLike() || c.line.LokiRestarted || r.RatchetProblem != "" {
		return
	}
	entry, isHeld := held[rowKey{c.line.Set, row.Shape, row.Range}]
	if !isHeld {
		if row.asGoodAsLoki() {
			add(&r.RatchetAdded, judge.Item{"set": c.line.Set, "shape": row.Shape, "range": row.Range, "added": c.line.Date, "commit": c.line.Commit})
		}
		return
	}
	why := row.lost(c.old)
	if why == "" {
		return
	}
	// The range starts at the newest line the row was still as good as Loki on, or when the ratchet took it in.
	since := judge.Text(entry, "commit")
	for _, e := range c.hist {
		if e.row.lostAtOnce() == "" && !e.row.coldSlower() {
			since = e.line.Commit
			break
		}
	}
	add(&r.RatchetLost, c.alert("ratchet", why, since))
}

// modePair is one mode of a row.
type modePair struct {
	Mode string
	judge.Pair
}

// pairs is the comparable modes of a row, cold first. A build that did not run the profile's setting has no proxy
// side. A first ask's cold run is held to its own bound, never to Loki's time.
func (r *report) pairs(row *Row) []modePair {
	cold := judge.Pair{Proxy: row.Cold, Loki: row.LokiCold, ProxyStatus: row.Status, LokiStatus: row.LokiStatus, Served: row.coldServed()}
	warm := judge.Pair{Proxy: row.P50, Loki: row.LokiP50, ProxyStatus: row.Status, LokiStatus: row.LokiStatus}
	if !row.likeForLike() {
		cold.Proxy, cold.ProxyStatus, warm.Proxy, warm.ProxyStatus = nil, judge.Status{}, nil, judge.Status{}
	}
	if r.firstAsk[[2]string{row.Shape, row.Range}] {
		return []modePair{{"warm", warm}}
	}
	return []modePair{{"cold", cold}, {"warm", warm}}
}

// before is the verdict of the previous line's row in a mode, "" without one.
func (c *comparison) before(mode string, bound float64) judge.Verdict {
	if p := c.oldPair(mode); p != nil {
		return judge.Judge(*p, bound)
	}
	return ""
}

func (c *comparison) oldPair(mode string) *judge.Pair {
	if c.old == nil {
		return nil
	}
	for _, p := range c.r.pairs(c.old) {
		if p.Mode == mode {
			return &p.Pair
		}
	}
	return nil
}

func with(i judge.Item, more judge.Item) judge.Item {
	out := judge.Item{}
	for _, m := range []judge.Item{i, more} {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// over2x keeps the list of rows above 2× Loki, cold and warm, by the same rule both ways: a row is added when this
// line and the one before have it above, removed when both have it within, and only announced when this line alone
// does. A listed row that measured lower is tightened.
func (c *comparison) over2x() {
	r, row := c.r, c.row
	key := func(mode string) judge.Key {
		return judge.Key{Profile: c.line.Profile, Set: c.line.Set, Shape: row.Shape, Range: row.Range, Mode: mode}
	}
	if i, listed := r.listed[key("cold")]; listed && r.firstAsk[[2]string{row.Shape, row.Range}] {
		add(&r.Over2xRemoved, with(i, judge.Item{"detail": "a first ask on a proxy without the selector's state: " +
			"held to its absolute bound (shapes.json first_ask_max_s), not to Loki's time"}))
	}
	for _, p := range r.pairs(row) {
		k, state := key(p.Mode), judge.Judge(p.Pair, judge.Ratio)
		measured, hasRatio := judge.RatioOf(p.Proxy, p.Loki)
		detail := secs(p.Proxy) + " against Loki's " + secs(p.Loki) + ", " + judge.TimesOf(p.Proxy, p.Loki)
		if state == judge.Within && measured > judge.Ratio {
			detail += fmt.Sprintf(" (inside the %.0f ms floor)", judge.MinGap*1000)
		}
		before := c.before(p.Mode, judge.Ratio)
		item, listed := r.listed[k]
		switch {
		case !listed && state == judge.Above:
			found := judge.Item{"profile": k.Profile, "set": k.Set, "shape": k.Shape, "range": k.Range, "mode": k.Mode,
				"kind": "over_2x", "commits": short(c.line.Commit)}
			if before != judge.Above {
				add(&r.Over2xNew, with(found, judge.Item{"detail": detail + "; added if the next run agrees"}))
				continue
			}
			r.listed[k] = with(judge.NewItem(k, p.Pair), judge.Item{"since": c.prev.Date, "commit": c.prev.Commit})
			add(&r.Over2xAdded, with(found, judge.Item{"detail": detail + ", and above 2× on the previous run too"}))
		case listed && state == judge.Above:
			if was, _ := judge.ListedRatio(item); hasRatio && measured < was {
				r.listed[k] = with(item, judge.Item{"ratio": measured, "proxy_s": p.Proxy.JSON(), "loki_s": p.Loki.JSON()})
			}
		case listed && state == judge.Within && before == judge.Within:
			add(&r.Over2xRemoved, with(item, judge.Item{"detail": detail + ", and within 2× on the previous run too"}))
		case listed && state == judge.Within:
			add(&r.Over2xPending, with(item, judge.Item{"detail": detail + "; removed if the next run agrees"}))
		}
	}
}

// acceptance holds the row to the registry's perf: blocks: a locked row above its bound (a warm one at once, a cold one
// when the line before was above too), a row that lost its place below Loki, and a row between 1× and 2×.
func (c *comparison) acceptance() {
	r, row := c.r, c.row
	for _, p := range r.pairs(row) {
		bound := r.in.Bounds.For(c.line.Set, row.Shape, p.Mode)
		r.in.Bounds.Covering(c.line.Set, row.Shape, p.Mode, func(id string, block registry.Perf) {
			if block.Locked {
				return
			}
			n := r.items[id]
			if n == nil {
				n = &itemCount{}
				r.items[id] = n
			}
			now, before := judge.Judge(p.Pair, block.MaxRatio), c.before(p.Mode, block.MaxRatio)
			if now == judge.Within && before == judge.Within {
				n.within++
			}
			if now == judge.Above || before == judge.Above {
				n.above++
			}
		})
		state := judge.Judge(p.Pair, bound.Ratio)
		if !state.Comparable() {
			continue
		}
		where := judge.Item{"profile": c.line.Profile, "set": c.line.Set, "shape": row.Shape, "range": row.Range, "mode": p.Mode, "ratio": nil}
		if v, ok := judge.RatioOf(p.Proxy, p.Loki); ok {
			where["ratio"] = v
		}
		detail := fmt.Sprintf("%s %s against Loki's %s, %s", p.Mode, secs(p.Proxy), secs(p.Loki), judge.TimesOf(p.Proxy, p.Loki))
		if bound.Locked() && state == judge.Above {
			c.lockedAbove(p.Mode, detail, bound, where)
		}
		band := judge.BandOf(p.Proxy.V, p.Loki.V)
		if band == judge.BandBetween {
			add(&r.Between, with(where, judge.Item{"detail": detail, "exception": list(bound.Exception), "locked": bound.Locked()}))
		}
		if was := c.oldPair(p.Mode); was != nil && band >= judge.BandBetween && judge.Judge(*was, judge.Ratio).Comparable() &&
			judge.BandOf(was.Proxy.V, was.Loki.V) == judge.BandBelow && slower(was.Proxy, p.Proxy) {
			add(&r.LostBelow, with(where, judge.Item{"detail": fmt.Sprintf("%s; below Loki on the previous run (%s against %s)",
				detail, secs(was.Proxy), secs(was.Loki))}))
		}
	}
}

func (c *comparison) lockedAbove(mode, detail string, bound judge.Bound, where judge.Item) {
	locks := make([]string, len(bound.LockedBy))
	for i, id := range bound.LockedBy {
		locks[i] = id + " since " + c.r.in.Bounds.Blocks[id].LockedSince
	}
	text := fmt.Sprintf("%s, above its %s bound in the %s profile (locked: %s)", detail, judge.Times(bound.Ratio), c.line.Profile,
		strings.Join(locks, ", "))
	since := ""
	if c.prev != nil {
		since = c.prev.Commit
	}
	switch {
	case mode == "warm":
		add(&c.r.Regressions, c.alert("locked", text, since))
	case c.before(mode, bound.Ratio) == judge.Above:
		if c.prev2 != nil {
			since = c.prev2.Commit
		}
		add(&c.r.Regressions, c.alert("locked", text+", held for two runs", since))
	default:
		add(&c.r.LockedPending, with(where, judge.Item{"detail": text + "; a regression if the next run agrees"}))
	}
}

// ready lists the unlocked items this run measured every set of, with a row within the bound on this run and the one
// before and none above it on either. People lock them.
func (r *report) ready(looked map[string]bool) {
	missing := map[string]bool{}
	for k, ids := range r.in.Bounds.Covers {
		for _, id := range ids {
			missing[id] = missing[id] || !looked[k[0]]
		}
	}
	for id, n := range r.items {
		if n.within > 0 && n.above == 0 && !missing[id] {
			r.Lockable = append(r.Lockable, id)
		}
	}
	sort.Strings(r.Lockable)
}

// bands adds the band of every comparable pair of a line.
func (r *report) bands(to map[bandKey]banded, l *Line) {
	for i := range l.Rows {
		row := &l.Rows[i]
		for _, p := range r.pairs(row) {
			if judge.Judge(p.Pair, judge.Ratio).Comparable() {
				to[bandKey{l.Profile, l.Set, row.Key, p.Mode}] = banded{judge.BandOf(p.Proxy.V, p.Loki.V), p.Proxy}
			}
		}
	}
}

// distributions is the distribution of the newest lines, and its ratchet against the previous full run and the one a
// week earlier, per profile and on the rows comparable on both.
func (r *report) distributions(commit string) {
	r.Distribution = map[string]judge.Distribution{}
	for k, v := range r.cur {
		if r.Distribution[k.Profile] == nil {
			r.Distribution[k.Profile] = judge.Distribution{}
		}
		r.Distribution[k.Profile].Add(k.Mode, v.Band)
	}
	if !r.AcceptanceActive {
		return
	}
	for _, against := range []struct {
		run   string
		bands map[bandKey]banded
	}{{"the previous full run", r.prev}, {"the full run a week earlier", r.week}} {
		for _, profile := range judge.Profiles {
			a := Against{profile, against.run, judge.Distribution{}, judge.Distribution{}}
			for k, now := range r.cur {
				was, both := against.bands[k]
				if !both || k.Profile != profile {
					continue
				}
				a.Old.Add(k.Mode, was.Band)
				// A worse band counts only when the proxy's own time got slower beyond the noise: a row whose time
				// held while Loki's moved, or that crossed an edge by a few milliseconds, keeps its old band.
				if now.Band > was.Band && !slower(was.Proxy, now.Proxy) {
					now.Band = was.Band
				}
				a.New.Add(k.Mode, now.Band)
			}
			if len(a.Old) == 0 {
				continue
			}
			r.DistributionRatchet = append(r.DistributionRatchet, a)
			for _, m := range judge.RatchetMoves(a.Old, a.New) {
				what := "rows above 2× Loki"
				if m.Share {
					what = "share below Loki"
				}
				add(&r.Regressions, judge.Item{"set": "all sets", "shape": profile + " " + m.Mode + ": " + what, "range": "—",
					"kind": "distribution", "detail": m.Detail + ", against " + against.run, "commits": commit})
			}
		}
	}
}

func list[T any](l []T) []any {
	out := make([]any, len(l))
	for i, v := range l {
		out[i] = v
	}
	return out
}

func distributionJSON(d judge.Distribution) map[string]any {
	out := map[string]any{}
	for mode, c := range d {
		out[mode] = map[string]any{"rows": c.Rows, "below": c.Below, "close": c.Close, "between": c.Between, "above": c.Above,
			"green": c.Green(), "share_below": c.ShareBelow(), "share_green": c.ShareGreen()}
	}
	return out
}

// JSON is alerts.json.
func (a *Alerts) JSON() []byte {
	byProfile, commits, ratchet := map[string]any{}, map[string]any{}, []any{}
	for p, d := range a.Distribution {
		byProfile[p] = distributionJSON(d)
	}
	for s, c := range a.Commits {
		commits[s] = c
	}
	for _, r := range a.DistributionRatchet {
		ratchet = append(ratchet, map[string]any{"profile": r.Profile, "against": r.Run, "old": distributionJSON(r.Old), "new": distributionJSON(r.New)})
	}
	doc := map[string]any{
		"regressions": list(a.Regressions), "improvements": list(a.Improvements), "loki_failed": list(a.LokiFailed), "range": commits,
		"ratchet": list(a.Ratchet), "ratchet_lost": list(a.RatchetLost), "ratchet_added": list(a.RatchetAdded),
		"ratchet_unmeasured": a.RatchetUnmeasured, "ratchet_problem": a.RatchetProblem,
		"over_2x": list(a.Over2x), "over_2x_new": list(a.Over2xNew), "over_2x_added": list(a.Over2xAdded),
		"over_2x_removed": list(a.Over2xRemoved), "over_2x_pending": list(a.Over2xPending), "over_2x_stale": list(a.Over2xStale),
		"over_2x_unjudged": list(a.Over2xUnjudged), "over_2x_active": a.Over2xActive, "over_2x_problem": a.Over2xProblem,
		"locked_pending": list(a.LockedPending), "lost_below": list(a.LostBelow), "between": list(a.Between),
		"lockable": list(a.Lockable), "acceptance_active": a.AcceptanceActive, "acceptance_problem": a.AcceptanceProblem,
		"distribution": byProfile, "distribution_ratchet": ratchet,
	}
	if len(a.SlowerNotes) > 0 {
		doc["slower_notes"] = list(a.SlowerNotes)
	}
	return pyjson.File(doc)
}
