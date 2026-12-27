package proxy

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// patternsForwardedHeader marks a /patterns request a peer forwarded to the pattern state's owner: the owner
// answers it from its own state, never forwarding it again. It counts only with the peers' token
// (X-Peer-Token).
const patternsForwardedHeader = "X-Loki-VL-Patterns-Forwarded"

// Only cache a peer answer built with the same sample and grouping rules.
const patternsVersionHeader = "X-Loki-VL-Patterns-Version"

// patternsForwardBudgetHeader carries, in milliseconds, how long the forwarding peer waits for the owner's answer.
// The owner stops its work for the request then (its VictoriaLogs reads get the rest as their timeout), and a
// forward that carries it is answered with patternsNoStateHeader when the owner's state cannot answer it. It
// counts only with the peers' token, like patternsForwardedHeader.
const patternsForwardBudgetHeader = "X-Loki-VL-Patterns-Forward-Budget"

// patternsNoStateHeader marks the owner's reply to a forward its pattern state cannot answer (no state for the
// selector: more lines than it builds from, a build running or no build slot free, a range it never answers from
// a state): the forwarding peer answers the request itself, without a state of its own, right away. The reply's
// body is an empty success and is never a client's answer: forwarded requests have their own response cache and
// flight keys on the owner (patternsForwardedKeyMark). patternsLinesHeader, when set, is the count of the range's
// lines the owner made on the way, so the forwarding peer does not count them again.
const (
	patternsNoStateHeader = "X-Loki-VL-Patterns-State"
	patternsLinesHeader   = "X-Loki-VL-Patterns-Lines"
)

// DefaultPatternsOwnerForwardTimeout is -patterns-owner-forward-timeout: how long a peer waits for the state
// owner's answer to a forwarded /patterns request (the owner may build the selector's state on it).
// DefaultPatternsOwnerForwardMargin is -patterns-owner-forward-margin: the part of a request's deadline kept for
// answering locally when the owner has not answered.
const (
	DefaultPatternsOwnerForwardTimeout = 5 * time.Second
	DefaultPatternsOwnerForwardMargin  = 2 * time.Second
)

// patternsOwnerAnswer is what the owner answered a forwarded /patterns request: patterns from its state
// (answered), or that its state cannot answer it (noState, with the range's lines when it counted them, -1
// otherwise). Neither is set when no peer was asked or the forward failed: the caller answers as it would without
// peers.
type patternsOwnerAnswer struct {
	probeTimeout bool
	entries      []patternResultEntry
	answered     bool
	noState      bool
	lines        int
}

// patternsForwardBudget is how long a forward may wait for the owner: -patterns-owner-forward-timeout, or less when
// the request has a deadline, which keeps -patterns-owner-forward-margin of it for answering locally. ok is false
// when nothing is left to forward with.
func (p *Proxy) patternsForwardBudget(ctx context.Context) (time.Duration, bool) {
	budget := p.patternsOwnerForwardTimeout
	if budget <= 0 {
		budget = DefaultPatternsOwnerForwardTimeout
	}
	if deadline, ok := ctx.Deadline(); ok {
		margin := p.patternsOwnerForwardMargin
		if margin < 0 {
			margin = 0
		}
		if remaining := time.Until(deadline) - margin; remaining < budget {
			budget = remaining
		}
	}
	return budget, budget > 0
}

// patternsNoStateAsked reports whether a peer forwarded the request to this proxy and reads the reply that its
// state cannot answer the request (a forward with a budget); a peer of an earlier release does not, and is
// answered with patterns as before.
func (p *Proxy) patternsNoStateAsked(r *http.Request) bool {
	return r.Header.Get(patternsForwardBudgetHeader) != "" && p.patternsForwardedToUs(r)
}

// withPatternsForwardDeadline bounds a forwarded request by the budget its peer sent: past it the peer answers the
// request itself, so the owner's work for it, its VictoriaLogs reads with it, stops then.
func (p *Proxy) withPatternsForwardDeadline(r *http.Request) (*http.Request, context.CancelFunc) {
	ms, err := strconv.ParseInt(r.Header.Get(patternsForwardBudgetHeader), 10, 64)
	if err != nil || ms <= 0 || !p.patternsForwardedToUs(r) {
		return r, func() {}
	}
	budget := time.Hour // a peer's budget is the forward timeout, minutes at most
	if ms < int64(budget/time.Millisecond) {
		budget = time.Duration(ms) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(r.Context(), budget)
	getRequestTelemetry(ctx).noteClientDeadline(ctx)
	return r.WithContext(ctx), cancel
}

// writePatternsNoState answers a forwarding peer that this proxy's state cannot answer its request, with the
// range's lines when they were counted (lines >= 0). The reply is kept out of the response caches.
func (p *Proxy) writePatternsNoState(w http.ResponseWriter, r *http.Request, lines int) {
	skipCompatStore(r.Context())
	w.Header().Set(patternsNoStateHeader, "none")
	if lines >= 0 {
		w.Header().Set(patternsLinesHeader, strconv.Itoa(lines))
	}
	p.writeJSON(w, patternsResponse{Status: "success", Data: []patternResultEntry{}})
}

// patternsForwardedKeyMark is appended to the response cache and flight keys of a forwarded /patterns request on
// the owner: its reply can be the no-state reply, which no client request may join or read from the cache.
func (p *Proxy) patternsForwardedKeyMark(endpoint string, r *http.Request) string {
	if endpoint != "patterns" || !p.patternsForwardedToUs(r) {
		return ""
	}
	return ":patterns-forwarded"
}

// patternStateKey names the pattern state of a request's tenant and selector across the fleet: its owner and
// replica in the peers' ring hold the state, so every peer answers the selector with the same patterns.
func (p *Proxy) patternStateKey(r *http.Request, scope patternQueryScope) string {
	// The horizon is in the key: a state trained from further back holds other clusters and samples.
	sum := sha256.Sum256([]byte(p.patternStateTenantKey(r) + "\x00" + scope.filter.String() + "\x00" + strconv.FormatInt(int64(p.patternsTrainHorizon/time.Second), 10) + p.patternsModel.keyMark()))
	return "patterns_state:" + hex.EncodeToString(sum[:]) + credentialScopeMark(p.fingerprintFromCtx(r.Context(), r))
}

// patternsForwardedToUs reports whether a peer forwarded the request to this proxy as the state's owner.
func (p *Proxy) patternsForwardedToUs(r *http.Request) bool {
	if r.Header.Get(patternsForwardedHeader) == "" || p.peerAuthToken == "" {
		return false
	}
	got := r.Header.Get("X-Peer-Token")
	return subtle.ConstantTimeEq(int32(len(got)), int32(len(p.peerAuthToken))) == 1 &&
		subtle.ConstantTimeCompare([]byte(got), []byte(p.peerAuthToken)) == 1
}

// patternsFromOwner answers a /patterns request from the peer that holds the selector's pattern state: the key's
// owner, then its replica, in ring order, the first that answers a presence check; at most one is forwarded to. The
// request goes to the peer's /loki/api/v1/patterns with the client's headers, so the peer reads it with the
// client's identity through its own middleware, the forward mark, so it answers from its own state, and the
// forward's budget (patternsForwardBudget). Nothing is answered when this proxy is the first of them that answers
// (it answers from its own state), the request was forwarded to it, there are no peers, no budget is left, or the
// forward fails: the caller answers locally. A peer whose state cannot answer the request says so at once
// (noState), and the caller answers it without a state.
func (p *Proxy) patternsFromOwner(r *http.Request, scope patternQueryScope) patternsOwnerAnswer {
	none := patternsOwnerAnswer{lines: -1}
	if p.peerCache == nil || p.peerAuthToken == "" || p.patternsForwardedToUs(r) {
		return none
	}
	if credentialScopeMark(p.fingerprintFromCtx(r.Context(), r)) != "" {
		// A request read with the caller's credentials keeps its pattern state
		// on this replica and its credentials off the peers.
		return none
	}
	self := p.peerCache.SelfAddr()
	key := p.patternStateKey(r, scope)
	for _, peer := range p.peerCache.Replicas(key) {
		if peer == self {
			return none
		}
		started := time.Now()
		// The forward may wait its budget while the owner builds the state, so a peer that does not answer a
		// presence check within the peer timeout (stopped, frozen, unreachable) is skipped first.
		if !p.peerCache.Reachable(peer, key) {
			p.observeInternalOperation(r.Context(), "patterns_owner", "peer_unreachable", time.Since(started))
			continue
		}
		budget, ok := p.patternsForwardBudget(r.Context())
		if !ok {
			p.observeInternalOperation(r.Context(), "patterns_owner", "no_budget", time.Since(started))
			return none
		}
		// Prefer the owner even when this replica could answer. When its
		// complete range is already here, wait at most one peer read.
		if wait := p.peerCache.RequestTimeout(); wait > 0 && wait < budget && p.localPatternCoverage(r, scope) {
			budget = wait
		}
		answer, err := p.forwardPatterns(r, peer, budget)
		switch {
		case err != nil:
			// One forward per request: a peer that failed or ran out of the budget is not followed by another,
			// whose wait would come on top of it; the request is answered locally.
			p.observeInternalOperation(r.Context(), "patterns_owner", "peer_failed", time.Since(started))
			reason := patternsForwardFailureOf(r.Context(), err)
			p.metrics.RecordPatternsForwardFailure(reason)
			if reason == metrics.PatternsForwardTimeout && r.Context().Err() == nil {
				p.observeInternalOperation(r.Context(), "patterns_fallback", "timeout", time.Since(started))
			}
			p.log.Debug("patterns owner forward failed", "peer", peer, "error", err)
			return none
		case answer.noState:
			p.observeInternalOperation(r.Context(), "patterns_owner", "no_state", time.Since(started))
		default:
			p.observeInternalOperation(r.Context(), "patterns_owner", "forwarded", time.Since(started))
		}
		return answer
	}
	return none
}

// localPatternCoverage is only a hint for the wait budget. Never wait for
// a build or create a tenant here. On a timeout the usual state path checks
// coverage again under the lock, including eviction, aging and refresh.
func (p *Proxy) localPatternCoverage(r *http.Request, scope patternQueryScope) bool {
	st := p.patternState
	if st == nil {
		return false
	}
	selector := scope.filter.String()
	key := p.patternStateTenantKey(r) + "\x00" + selector
	st.mu.Lock()
	t := st.tenants[key]
	st.mu.Unlock()
	if t == nil || t.building.Load() {
		return false
	}
	select {
	case t.mu.ch() <- struct{}{}:
		defer t.mu.Unlock()
	default:
		return false
	}
	from := st.now().Add(-st.model.retention())
	if p.patternsFullRange {
		from = from.Truncate(time.Hour)
	}
	s := t.selectors[selector]
	return s != nil && !s.building && s.fromNs <= scope.startNs &&
		scope.startNs >= from.UnixNano() &&
		s.toNs >= patternSamplesEndNs(scope.endNs)
}

// budgetMillis is budget in whole milliseconds, at least 1.
func budgetMillis(budget time.Duration) int64 {
	if ms := budget.Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// forwardPatterns sends the client's /patterns request to a peer, waiting at most budget, and reads its answer.
func (p *Proxy) forwardPatterns(r *http.Request, peer string, budget time.Duration) (patternsOwnerAnswer, error) {
	ctx, cancel := context.WithTimeout(r.Context(), budget)
	defer cancel()
	target := url.URL{Scheme: "http", Host: peer, Path: "/loki/api/v1/patterns", RawQuery: r.URL.RawQuery}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return patternsOwnerAnswer{}, err
	}
	for name, values := range r.Header {
		switch http.CanonicalHeaderKey(name) {
		case "Connection", "Keep-Alive", "Transfer-Encoding", "Te", "Trailer", "Upgrade", "Proxy-Authorization", "Accept-Encoding", "Content-Length":
			continue
		}
		req.Header[name] = append([]string(nil), values...)
	}
	req.Header.Set("X-Peer-Token", p.peerAuthToken)
	req.Header.Set(patternsForwardedHeader, "1")
	req.Header.Set(patternsForwardBudgetHeader, strconv.FormatInt(budgetMillis(budget), 10))
	resp, err := p.client.Do(req)
	if err != nil {
		return patternsOwnerAnswer{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		// Only a matching owner can identify a timed-out backend probe.
		// Losing the peer or exhausting its forward budget still permits a local read.
		if resp.StatusCode == http.StatusGatewayTimeout && resp.Header.Get(patternsVersionHeader) == p.patternsKeyPrefix() && resp.Header.Get(patternsNoStateHeader) == "probe-timeout" {
			return patternsOwnerAnswer{probeTimeout: true}, nil
		}
		return patternsOwnerAnswer{}, patternsPeerStatusError{resp.StatusCode}
	}
	if resp.Header.Get(patternsNoStateHeader) == "none" {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		lines, err := strconv.Atoi(resp.Header.Get(patternsLinesHeader))
		if err != nil || lines < 0 {
			lines = -1
		}
		return patternsOwnerAnswer{noState: true, lines: lines}, nil
	}
	if resp.Header.Get(patternsVersionHeader) != p.patternsKeyPrefix() {
		return patternsOwnerAnswer{}, errPatternCounts{"incompatible peer patterns version"}
	}
	body, err := readBodyLimited(resp.Body, maxPatternsPeerSnapshotBytes)
	if err != nil {
		return patternsOwnerAnswer{}, err
	}
	var answer struct {
		Status string               `json:"status"`
		Data   []patternResultEntry `json:"data"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return patternsOwnerAnswer{}, err
	}
	if answer.Status != "success" {
		return patternsOwnerAnswer{}, errPatternCounts{"peer answered " + answer.Status}
	}
	return patternsOwnerAnswer{entries: answer.Data, answered: true, lines: -1}, nil
}

// patternsPeerStatusError is a forward the peer answered with a status other than 200.
type patternsPeerStatusError struct{ status int }

func (e patternsPeerStatusError) Error() string {
	return "patterns counts: peer status " + http.StatusText(e.status)
}

// patternsForwardFailureOf is why a forward of the request of ctx failed with
// err, from the error's type (never its text).
func patternsForwardFailureOf(ctx context.Context, err error) metrics.PatternsForwardFailure {
	var (
		status patternsPeerStatusError
		netErr net.Error
	)
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return metrics.PatternsForwardCanceled
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return metrics.PatternsForwardTimeout
	case errors.As(err, &status):
		return metrics.PatternsForwardStatus
	case errors.Is(err, errBodyTooLarge):
		return metrics.PatternsForwardTooLarge
	}
	return metrics.PatternsForwardError
}
