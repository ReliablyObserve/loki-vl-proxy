package proxy

import (
	"bufio"
	"bytes"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A size hint is never evidence. Multiple timestamps for one selector
// disable the hint. The full tenant, stream and every current entry must
// still match the archive before changing the requested page.
type orderReadHint struct {
	stamp int64
	rows  int
}

func (e *orderEvidence) rememberReadSize(tenant, stamp string, stream map[string]string, n int) {
	ts, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return
	}
	// A multi-label stream cannot prove selector cardinality. Index
	// only its primary stream field as a discovery hint, never a size.
	// This keeps at most one key per group and cannot enlarge log pages.
	simple := len(stream) == 1
	if len(stream) == 2 && stream["service_name"] != "" {
		for name, value := range stream {
			if name != "service_name" {
				simple = stream["service_name"] == value
			}
		}
	}
	if !simple {
		if name := e.primaryStreamField; name != "" && stream[name] != "" {
			if e.hints == nil {
				e.hints = make(map[[32]byte]orderReadHint)
			}
			e.hints[orderDigest([3]string{tenant, name, stream[name]})] = orderReadHint{}
		}
		return
	}
	for name, value := range stream {
		if len(stream) == 2 && (name == "service_name" || stream["service_name"] != value) {
			continue
		}
		if e.hints == nil {
			e.hints = make(map[[32]byte]orderReadHint)
		}
		k := orderDigest([3]string{tenant, name, value})
		if _, seen := e.hints[k]; seen {
			e.hints[k] = orderReadHint{}
		} else {
			e.hints[k] = orderReadHint{ts, n}
		}
	}
}

type combinedOrderRead struct {
	limit, seen int
	raw         []byte
	overflow    bool
}

func (o *logOrderObservation) combinedRead(p *Proxy, r *http.Request) *combinedOrderRead {
	q, err := parsedLogQuery(r.FormValue("query"))
	if err != nil || q == nil || q.Selector == nil || len(q.Selector.Matchers) != 1 || o.limit <= 0 {
		return nil
	}
	m := q.Selector.Matchers[0]
	if m.Op != logql.MatchEq || m.Value == "" || m.Name == o.drop {
		return nil
	}
	hint := o.index.evidence.hints[orderDigest([3]string{getOrgID(r.Context()), m.Name, m.Value})]
	if hint.rows < o.limit || hint.rows < 2 || hint.rows+1 > o.verificationLimit(p, r) {
		return nil
	}
	lo, hi, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
	if !ok || hint.stamp < lo || hint.stamp >= hi {
		return nil
	}
	return &combinedOrderRead{limit: hint.rows + 1}
}

// Retain at most one archive line's worth of VL rows for verification.
// Only the original prefix enters the ordinary decoder, even on failure.
func (c *combinedOrderRead) capture(line []byte, limit int) bool {
	c.seen++
	if !c.overflow && len(c.raw)+len(line)+1 <= bufio.MaxScanTokenSize {
		c.raw = append(c.raw, line...)
		c.raw = append(c.raw, '\n')
	} else {
		c.overflow = true
		c.raw = nil
	}
	return c.seen > limit
}

func (o *logOrderObservation) verificationLimit(p *Proxy, r *http.Request) int {
	pages := p.labelFilterRefillMaxPages
	if o.index.history {
		pages = o.index.historyPages
	}
	if pages <= 1 || o.limit > o.rowsAllowed {
		return 0
	}
	// Bound the extra read by both the remaining page budget and tenant cap.
	pageCap := o.rowsAllowed
	if o.index.evidence != nil {
		pageCap++
	} // Allow the completeness sentinel for a one-row page.
	n := min(o.rowsAllowed+1, o.limit*min(pages, pageCap))
	if capRows := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery; capRows > 0 {
		n = min(n, capRows)
	}

	return n
}

func (o *logOrderObservation) verificationBody(p *Proxy, r *http.Request, params url.Values, n int) io.ReadCloser {
	if c := o.combined; c != nil {
		if c.overflow || c.seen >= c.limit || c.limit > n {
			return nil
		}
		return io.NopCloser(bytes.NewReader(c.raw))
	}
	o.index.refills.Add(1)
	next := cloneURLValues(params)
	next.Set("limit", strconv.Itoa(n))
	resp, err := p.vlPost(r.Context(), "/select/logsql/query", next)
	if err != nil {
		return nil
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil
	}

	return resp.Body
}
