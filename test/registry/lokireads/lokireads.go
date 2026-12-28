// Package lokireads reads from Loki's own query statistics whether a count read every line once. A Loki that holds the
// seed in memory and in storage reads both copies and drops one: the count is right, the time is not.
package lokireads

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Reads is what one count over non-overlapping windows cost Loki.
type Reads struct {
	Counted    int64 // the lines the answer counts
	Lines      int64 // the lines Loki processed for it
	Duplicates int64 // the lines it dropped as a second copy
}

type source struct {
	Store struct {
		Chunk struct {
			TotalDuplicates int64 `json:"totalDuplicates"`
		} `json:"chunk"`
	} `json:"store"`
}

type reply struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Values [][2]any `json:"values"`
		} `json:"result"`
		Stats struct {
			Summary *struct {
				TotalLinesProcessed int64 `json:"totalLinesProcessed"`
			} `json:"summary"`
			Querier  source `json:"querier"`
			Ingester source `json:"ingester"`
		} `json:"stats"`
	} `json:"data"`
}

// Read reads the query_range answer of a count_over_time whose range is its step.
func Read(in io.Reader) (Reads, error) {
	var r reply
	if err := json.NewDecoder(in).Decode(&r); err != nil {
		return Reads{}, fmt.Errorf("the answer to the count cannot be read: %w", err)
	}
	if r.Status != "success" || r.Data.Stats.Summary == nil {
		return Reads{}, errors.New("the answer to the count is no success with statistics")
	}
	out := Reads{
		Lines:      r.Data.Stats.Summary.TotalLinesProcessed,
		Duplicates: r.Data.Stats.Querier.Store.Chunk.TotalDuplicates + r.Data.Stats.Ingester.Store.Chunk.TotalDuplicates,
	}
	for _, series := range r.Data.Result {
		for _, v := range series.Values {
			text, _ := v[1].(string)
			n, err := strconv.ParseFloat(text, 64)
			if err != nil || n < 0 || n != math.Trunc(n) || n > 1<<53 {
				return Reads{}, fmt.Errorf("the count has the sample %v, which is no number of lines", v[1])
			}
			out.Counted += int64(n)
		}
	}
	return out, nil
}

// Problem says why the Loki that read r is no reference, nil when it is one. The harness has compared the count with
// VictoriaLogs before, on every profile, so profiles without a problem also read the same lines.
func (r Reads) Problem() error {
	switch {
	case r.Counted == 0:
		return errors.New("the reference Loki counted no line of the seed")
	case r.Duplicates > 0:
		return fmt.Errorf("the reference Loki holds %d of the %d seeded lines twice, in memory and in storage, and reads both: "+
			"its times are no reference", r.Duplicates, r.Counted)
	case r.Lines != r.Counted:
		return fmt.Errorf("the reference Loki processed %d lines to count %d: its times are no reference", r.Lines, r.Counted)
	}
	return nil
}

// Slice is the step and the range of the count.
const Slice = 600

// Count asks Loki at base for query over the slices in (start, end] and reads what it cost.
func Count(base, query string, start, end int64) (Reads, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	params := url.Values{"query": {query}, "step": {strconv.Itoa(Slice)},
		"start": {strconv.FormatInt((start/Slice+1)*Slice, 10)}, "end": {strconv.FormatInt(end/Slice*Slice, 10)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/loki/api/v1/query_range?"+params.Encode(), nil)
	if err != nil {
		return Reads{}, err
	}
	req.Header.Set("X-Scope-OrgID", "0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return Reads{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	return Read(resp.Body)
}

// Wait returns once Loki at base has nothing left to flush and holds no chunk in memory, or fails after limit.
func Wait(base string, limit, every time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	last := "it did not answer /metrics"
	for {
		if chunks, queued, err := held(ctx, base); err == nil {
			if chunks == 0 && queued == 0 {
				return nil
			}
			last = fmt.Sprintf("%.0f chunks are in memory and %.0f flushes wait", chunks, queued)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the reference Loki did not write the seed out of its memory in %s: %s", limit, last)
		case <-time.After(every):
		}
	}
}

// held returns the chunks Loki's ingester holds and the flushes it has queued.
func held(ctx context.Context, base string) (chunks, queued float64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/metrics", nil)
	if err != nil {
		return 0, 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, errors.New(resp.Status)
	}
	seen := false
	lines := bufio.NewScanner(resp.Body)
	for lines.Scan() {
		f := strings.Fields(lines.Text())
		if len(f) != 2 {
			continue
		}
		switch name, _, _ := strings.Cut(f[0], "{"); name {
		case "loki_ingester_memory_chunks":
			n, bad := strconv.ParseFloat(f[1], 64)
			chunks, seen, err = chunks+n, true, errors.Join(err, bad)
		case "loki_ingester_flush_queue_length":
			n, bad := strconv.ParseFloat(f[1], 64)
			queued, err = queued+n, errors.Join(err, bad)
		}
	}
	if err = errors.Join(err, lines.Err()); err == nil && !seen {
		err = errors.New("no loki_ingester_memory_chunks in /metrics")
	}
	return chunks, queued, err
}

// Run is the command: "wait <url> <seconds>" waits for the seed to leave Loki's memory (Wait), "check <url> <query>
// <start> <end>" asks for the seed's count and refuses a Loki that did not read each line once (Problem).
func Run(args []string, out io.Writer) error {
	switch {
	case len(args) == 3 && args[0] == "wait":
		seconds, err := strconv.ParseFloat(args[2], 64)
		if err != nil {
			return err
		}
		return Wait(args[1], time.Duration(seconds*float64(time.Second)), time.Second)
	case len(args) == 5 && args[0] == "check":
		start, err := strconv.ParseInt(args[3], 10, 64)
		if err != nil {
			return err
		}
		end, err := strconv.ParseInt(args[4], 10, 64)
		if err != nil {
			return err
		}
		reads, err := Count(args[1], args[2], start, end)
		if err != nil {
			return err
		}
		if err := reads.Problem(); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "Loki read %d lines to count %d, none twice\n", reads.Lines, reads.Counted)
		return err
	}
	return fmt.Errorf("arguments %q: want wait <url> <seconds> or check <url> <query> <start> <end>", args)
}
