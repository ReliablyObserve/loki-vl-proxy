package proxy

import (
	"bufio"
	"context"
	stdjson "encoding/json"
	"io"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The series verdict of the root chunks.
//
// A window of more series than the series limit (a request id on every line, over a day) is read in time chunks, and
// the request ends with Loki's series-limit error once the merged series, named by their Loki labels, pass the
// limit (rootChunks.add): late in the window, after most of its stats answers were read, decoded and merged.
//
// The error needs only the count of the window's Loki series. VictoriaLogs counts the canonical series of a window in
// one call (count_uniq of the series value), a second of its time and a few bytes where the chunks read the stats of
// the window: measured on VictoriaLogs v1.49.0 and v1.56.0, 24 h of 1.2 million series, 1.0 s against about 7 s of
// chunk reads and 1.2 GB. That count is the count of Loki's series only when no two canonical values name one Loki
// series (keys Loki names alike, rootAlikeGroups), which merge and lower it. So the count answers the request only
// when the window's parsed keys are proved alike-free, and only in the direction that ends the request: a count over the
// limit. Any other outcome (a count within the limit, a key listing that proves nothing, a call that fails, rows the
// conversion check rejects) leaves the chunks to answer as before.
//
// The probe runs beside the first chunk reads and cancels them when it decides, so a window that does not decide pays
// two VictoriaLogs calls beside its reads and no wall time. It runs only for a window whose rows pass the series limit
// (a window of fewer rows holds fewer series).

// rootVerdictKeyPrefix is the prefix of the parsed keys in the canonical value (rootIdentityPrefix).
const rootVerdictKeyPrefix = rootIdentityPrefix

// rootVerdictListingBytes is the size of the key listing the probe reads: a window with more distinct parsed keys than
// fit is not a window of a few fields, and gives no verdict.
const rootVerdictListingBytes = 256 << 10

// rootVerdictProbeRuns reports whether the verdict probe runs for c: the request holds the Loki series limit (not a
// Logs Drilldown request, which keeps its first series), the window's rows can hold more series than the limit, and
// the request's conversion check counts the label's rejected values (the count then separates the rows the conversion
// rejects, whose error comes first). Each run and each bypass is counted by outcome (eligible, bypass_partial,
// bypass_gate; then over when the probe decides, failed, rejected, within or unproved when the chunks answer): the
// probe only ever shortens a request after a proof, and an unknown or failed proof leaves the chunks as they were.
func (p *Proxy) rootVerdictProbeRuns(ctx context.Context, c rootChunkRead, gate rootCountingGate) bool {
	if p.requestBounds(ctx).Check(limitspec.QuerySeries, c.rows) == nil {
		return false // the rows cannot pass the limit: not eligible, nothing counted
	}
	switch {
	case requestKeepsPartialSeries(ctx):
		p.rootStage("series_verdict", "bypass_partial", time.Now())
	case !gate.ok:
		p.rootStage("series_verdict", "bypass_gate", time.Now())
	default:
		p.rootStage("series_verdict", "eligible", time.Now())
		return true
	}
	return false
}

// rootPlainKey reports a parsed key that Loki names as it is: ASCII letters, digits and underscores, starting with a
// letter. Two such keys are two labels (Loki's sanitizing, which turns any other character into an underscore, changes
// neither), and none starts with the underscores of the labels Loki adds itself.
func rootPlainKey(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		b := key[i]
		switch {
		case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z':
		case i > 0 && (b >= '0' && b <= '9' || b == '_'):
		default:
			return false
		}
	}
	return true
}

// rootKeysAlikeFree reports whether the parsed keys name distinct Loki labels that no other label of the series takes:
// every key is plain (rootPlainKey) and the namer of the request, given a canonical value that holds only that key
// beside the window's stream labels and the level fields, writes exactly the key as a label, with its value. A key the
// namer renames (a stream label of the same name: the _extracted suffix), merges into another label or hides leaves the
// window unproved. The naming is the request's own (rootNamer), so the proof holds where the answer is written.
func (p *Proxy) rootKeysAlikeFree(ctx context.Context, c rootChunkRead, keys, streamNames []string) bool {
	if len(keys) == 0 {
		return false
	}
	n := p.newRootNamer(ctx, c.exposure, c.spec)
	defer n.close()
	stream := rootVerdictStream(streamNames)
	canonical := func(key string) string {
		fields := []string{`level=` + strconv.Quote("info"), `detected_level=` + strconv.Quote("info")}
		if key != "" {
			fields = append(fields, rootVerdictKeyPrefix+key+`=`+strconv.Quote("x"))
		}
		fields = append(fields, `_stream=`+strconv.Quote(stream))
		sort.Strings(fields)
		return "{" + strings.Join(fields, ",") + "}"
	}
	base, ok := n.metric(canonical(""))
	if !ok {
		return false
	}
	for _, key := range keys {
		if !rootPlainKey(key) || key == c.spec.unwrapField || key == "level" || key == "detected_level" || key == "service_name" {
			return false
		}
		metric, ok := n.metric(canonical(key))
		if !ok {
			return false
		}
		added := 0
		for name, value := range metric {
			if base[name] == value {
				continue
			}
			if name != key || value != "x" {
				return false
			}
			added++
		}
		if added != 1 || len(metric) != len(base)+1 {
			return false
		}
	}
	return true
}

// rootVerdictStream is a stream the canonical values of the proof carry: one value for every stream label name.
func rootVerdictStream(names []string) string {
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	var b strings.Builder
	b.WriteByte('{')
	for i, name := range sorted {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(strconv.Quote("v"))
	}
	b.WriteByte('}')
	return b.String()
}

// rootVerdictKeys lists the parsed keys of the window's rows, from the field names of the merge's own pipeline. ok is
// false for a listing that fails, outgrows rootVerdictListingBytes or holds a name it cannot read.
func (p *Proxy) rootVerdictKeys(ctx context.Context, c rootChunkRead, from, to time.Time) (keys []string, ok bool) {
	resp, err := p.rateCounterQuery(ctx, c.base+" | field_names", from, to)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	body := &io.LimitedReader{R: resp.Body, N: rootVerdictListingBytes}
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var row struct {
			Name string `json:"name"`
		}
		if stdjson.Unmarshal([]byte(line), &row) != nil {
			return nil, false
		}
		if key, found := strings.CutPrefix(row.Name, rootVerdictKeyPrefix); found {
			keys = append(keys, key)
		}
	}
	return keys, sc.Err() == nil && body.N != 0
}

// rootVerdictStreams lists the stream label names of the window's selector (the listing the field probe reads).
func (p *Proxy) rootVerdictStreams(ctx context.Context, c rootChunkRead, from, to time.Time) ([]string, bool) {
	head := c.base
	if at := translator.FirstTopLevelPipe(c.base); at >= 0 {
		head = c.base[:at]
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(head))
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	ctx = context.WithValue(ctx, rootFieldListingKey{}, true)
	names, err := p.seriesMetadataListing(ctx, "/select/logsql/stream_field_names", "smsfn:", params)
	return names, err == nil
}

// rootSeriesVerdictOf is the verdict probe: the Loki series-limit error when the window's canonical series pass the
// series limit and its parsed keys are alike-free (so they are as many Loki series), nil in every other case.
func (p *Proxy) rootSeriesVerdictOf(ctx context.Context, c rootChunkRead, gate rootCountingGate) error {
	started := time.Now()
	from, to := c.startT.Add(-c.window), c.endT
	bounds := p.requestBounds(ctx)
	var (
		series   int64
		rejected bool
		counted  bool
		keys     []string
		keysOK   bool
		streams  []string
		streamOK bool
		wg       sync.WaitGroup
	)
	// The count and the key listing read the same rows and run together: two calls, one wall time.
	wg.Add(2)
	go func() {
		defer wg.Done()
		series, rejected, counted = p.rootSeriesCountRejected(ctx, gate, "", from, to)
	}()
	go func() {
		defer wg.Done()
		keys, keysOK = p.rootVerdictKeys(ctx, c, from, to)
	}()
	streams, streamOK = p.rootVerdictStreams(ctx, c, from, to)
	wg.Wait()
	if ctx.Err() != nil {
		return nil
	}
	err := bounds.Check(limitspec.QuerySeries, series)
	switch {
	case !counted || !keysOK || !streamOK:
		p.rootStage("series_verdict", "failed", started)
	case rejected:
		p.rootStage("series_verdict", "rejected", started)
	case err == nil:
		p.rootStage("series_verdict", "within", started)
	case !p.rootKeysAlikeFree(ctx, c, keys, streams):
		p.rootStage("series_verdict", "unproved", started)
	default:
		p.rootStage("series_verdict", "over", started)
		return err
	}
	return nil
}

// startRootSeriesVerdict starts the verdict probe of c beside its reads when it runs (rootVerdictProbeRuns); decided
// is called, once, with Loki's series-limit error when the probe decides. The returned stop ends the probe and waits
// for it, so none outlives the request.
func (p *Proxy) startRootSeriesVerdict(ctx context.Context, c rootChunkRead, decided func(error)) (stop func()) {
	gate := rootCountingGateOf(ctx, c.base)
	if !p.rootVerdictProbeRuns(ctx, c, gate) {
		return func() {}
	}
	probeCtx, cancel := context.WithCancel(ctx)
	type outcome struct{ panicked any }
	done := make(chan outcome, 1)
	go func() {
		var o outcome
		defer func() {
			o.panicked = recover()
			done <- o
		}()
		if err := p.rootSeriesVerdictOf(probeCtx, c, gate); err != nil {
			decided(err)
		}
	}()
	return func() {
		cancel()
		if o := <-done; o.panicked != nil {
			panic(o.panicked) // the request's, as without the probe (rootCountBesideLookup)
		}
	}
}
