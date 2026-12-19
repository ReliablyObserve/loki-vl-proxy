package proxy

import (
	"net/http"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Parse the original bounds once, before alignment. Keep absent and invalid
// bounds distinct so a malformed end does not hide a valid start in analytics.
type clientWindow struct {
	startNs, endNs          int64
	hasStart, hasEnd, valid bool
}

func readClientWindow(endpoint string, r *http.Request) clientWindow {
	var w clientWindow
	w.valid = true
	if endpoint == "query" {
		if raw := strings.TrimSpace(r.FormValue("time")); raw != "" {
			w.startNs, w.hasStart = lokiBoundUnixNano(raw)
			w.endNs, w.hasEnd, w.valid = w.startNs, w.hasStart, w.hasStart
		}
		return w
	}
	if raw := strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to"))); raw != "" {
		w.endNs, w.hasEnd = lokiBoundUnixNano(raw)
		w.valid = w.hasEnd
	}
	if raw := strings.TrimSpace(firstNonEmpty(r.FormValue("start"), r.FormValue("from"))); raw != "" {
		w.startNs, w.hasStart = lokiBoundUnixNano(raw)
		w.valid = w.valid && w.hasStart
	}
	return w
}

func (p *Proxy) requestTimeShape(endpoint string, r *http.Request, now time.Time, w clientWindow) (metrics.TimeShapeEnd, metrics.TimeShapeStart, bool) {
	if !w.valid {
		return 0, 0, false
	}
	end := metrics.TimeShapeEndNearNow
	if w.hasEnd {
		endNs := w.endNs
		age := time.Duration(max(now.UnixNano()-endNs, 0))
		window, nearNowOn := p.nearNowWindow(endpoint)
		switch {
		case nearNowOn && age <= window:
		case age <= p.queryRangeFreshness:
			end = metrics.TimeShapeEndFresh
		default:
			end = metrics.TimeShapeEndSettled
		}
	}
	start := metrics.TimeShapeStartNone
	if w.hasStart {
		startNs := w.startNs
		var step time.Duration
		stepOK := false
		if raw := strings.TrimSpace(r.FormValue("step")); raw != "" {
			step, stepOK = stepWithoutAllocating(raw)
		}
		switch {
		case stepOK && step > 0 && startNs%int64(step) == 0:
			start = metrics.TimeShapeStartStep
		case startNs%int64(time.Minute) == 0:
			start = metrics.TimeShapeStartMinute
		}
	}
	return end, start, true
}
