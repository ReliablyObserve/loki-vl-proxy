package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

type requestRoutingKey struct{}

// Configuration maps are immutable after publication. A request and its child
// work retain the same map across reload; a child tenant resolves within it.
type requestRouting struct {
	tenants    map[string]TenantMapping
	label      string
	translator *LabelTranslator
	namespace  string
	// aliases memoises the request's label translator view (labelsFor), so every
	// step of one request reads the same learned aliases.
	aliases *aliasViewMemo
	// streamNames holds the tenant's stream label names the request read first (tenantStreamLabelNames), so every
	// key and translation of one request reads the same names.
	streamNames *streamLabelNamesView
}

func (p *Proxy) routingForContext(ctx context.Context) requestRouting {
	if routing, ok := ctx.Value(requestRoutingKey{}).(requestRouting); ok {
		return routing
	}
	if original, ok := ctx.Value(origRequestKey).(*http.Request); ok && original != nil {
		if routing, ok := original.Context().Value(requestRoutingKey{}).(requestRouting); ok {
			return routing
		}
	}
	p.configMu.RLock()
	defer p.configMu.RUnlock()
	return requestRouting{tenants: p.tenantMap, label: p.tenantLabel, translator: p.labelTranslator, namespace: p.routingNamespace}
}

func (p *Proxy) withRequestScope(r *http.Request) *http.Request {
	routing := p.routingForContext(r.Context())
	orgChanged := getOrgID(r.Context()) != r.Header.Get("X-Scope-OrgID")
	if orgChanged {
		r = r.WithContext(context.WithValue(r.Context(), authFingerprintKey, nil))
	}
	if routing.aliases == nil || orgChanged {
		// A request scoped again (a handler after the middleware) keeps its view; a part of a multi-tenant request
		// gets its own.
		routing.aliases = &aliasViewMemo{}
		routing.streamNames = &streamLabelNamesView{}
	}
	r = r.WithContext(context.WithValue(r.Context(), requestRoutingKey{}, routing))
	r = withOrgID(r)
	if _, ok := r.Context().Value(authFingerprintKey).(string); !ok {
		r = p.injectAuthFingerprint(r)
	}
	return r
}

func (p *Proxy) contextScopeFingerprint(ctx context.Context) string {
	if f := placeholderExclusionFrom(ctx); f != "" {
		// The reads of a request with a placeholder exclusion carry it in
		// extra_filters: their answers are kept apart (json_line_keys.go).
		sum := sha256.Sum256([]byte(f))
		return p.contextScopeFingerprintOf(ctx) + ":placeholder-excluded:" + hex.EncodeToString(sum[:8])
	}
	return p.contextScopeFingerprintOf(ctx)
}

func (p *Proxy) contextScopeFingerprintOf(ctx context.Context) string {
	if original, ok := ctx.Value(origRequestKey).(*http.Request); ok && original != nil {
		return p.fingerprintFromCtx(ctx, original.WithContext(ctx))
	}
	r := (&http.Request{Header: make(http.Header)}).WithContext(ctx)
	r.Header.Set("X-Scope-OrgID", getOrgID(ctx))
	return p.forwardedAuthFingerprint(r)
}

// scopeFingerprint is deterministic across replicas/restarts, excludes learned
// aliases, and versions all existing response/cache identities. Never expose its
// input (which can contain backend credentials) in logs or cache key text.
func (p *Proxy) scopeFingerprint(ctx context.Context, orgID string) string {

	routing := p.routingForContext(ctx)
	namespace := routing.namespace
	if namespace == "" {
		namespace = p.buildRoutingNamespace(routing)
	}
	// A tenant with a delete known carries its delete generation and active
	// tombstones (delete_tombstones.go): answers cached before a delete are
	// not read again, and answers computed under a tombstone are kept apart.
	// A request without an org reads the default tenant (resolveTenant), so a
	// delete of that tenant moves its identity too.
	del := p.deleteScopeForOrg(ctx, orgID)
	if orgID == "" {
		if del == "" {
			return namespace
		}
		sum := sha256.Sum256([]byte(namespace + "\n" + del))
		return hex.EncodeToString(sum[:])
	}
	if del != "" {
		sum := sha256.Sum256([]byte(namespace + orgID + "\n" + del))
		return hex.EncodeToString(sum[:])
	}
	sum := sha256.Sum256([]byte(namespace + orgID))
	return hex.EncodeToString(sum[:])
}

// learnedAliasesPerTenantVersion ends the routing namespace of a proxy that learns field aliases
// (-label-style=underscores): earlier builds kept the learned aliases in one map shared by every tenant, so an
// answer they cached may have been translated with another tenant's aliases (label_alias_scopes.go). Every cache
// identity that carries the namespace changes with it, in memory, on disk and on peers, so such answers are never
// read again; a proxy that learns no alias keeps its identities.
const learnedAliasesPerTenantVersion = "learned-aliases-per-tenant-v1"

// Old replies under a reserved-field alias can contain the stream matcher's incorrect newline answer.
// Only configurations with such mappings change namespace; ordinary field mappings retain their identities.
const mappedReservedRegexpVersion = "mapped-reserved-regexp-v1"

// Called at startup/reload. Only a namespace digest is retained; credentials
// never become cache-key text, nor an unkeyed digest input. Including all mappings also invalidates sibling
// tenant caches on reload, without any unbounded per-tenant memo table.
func (p *Proxy) buildRoutingNamespace(routing requestRouting) string {
	parts := p.routingNamespaceParts(routing)
	if routing.translator != nil && routing.translator.style == LabelStyleUnderscores {
		parts = append(parts, learnedAliasesPerTenantVersion)
	}
	if routing.translator != nil && routing.translator.reservedRegexpMappings {
		parts = append(parts, mappedReservedRegexpVersion)
	}
	data, _ := json.Marshal(parts)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// routingNamespaceParts is what the routing namespace digests, as earlier builds digested it.
func (p *Proxy) routingNamespaceParts(routing requestRouting) []any {
	backend, cold := p.backendInKeys(), ""
	if p.coldRouter != nil {
		cold = p.urlInKeys(p.coldRouter.coldBackend)
	}
	var style LabelStyle
	var fields map[string]string
	var otel bool
	if routing.translator != nil {
		style, fields, otel = routing.translator.style, routing.translator.vlToLoki, routing.translator.translateOTel
	}
	// Backend header values (the -backend-basic-auth credentials) enter as
	// keyed digests only (credential_digest.go); with none set the namespace
	// is what it was.
	headers := p.backendHeadersInKeys
	if headers == nil && len(p.backendHeaders) > 0 {
		headers = p.credentialDigester().headerValues(p.backendHeaders)
	}
	parts := []any{"scope-v3", backend, cold, headers, routing.tenants, routing.label, style, fields, otel, p.forwardTenantHeader}
	if p.jsonLineFieldsAsLineKeys {
		// Placeholder rows read as JSON lines answer otherwise: every cache
		// identity of such a proxy is its own (json_line_keys.go).
		parts = append(parts, "json-line-fields-as-line-keys")
	}
	if lt := routing.translator; lt.listsAliases() {
		// The alias and both modes list other names than the default, with the
		// same answer names between them: their cache identities are their own.
		// The default mode keeps the identities of builds without the setting.
		// names-v2: the metadata names of the both mode (each metadata field
		// mode's own names and the aliases) differ from earlier builds of these
		// modes, so they carry the metadata field mode too.
		// alias-reads-v1: the alias and both modes read a stream field stored
		// under an alias's own name after a parser, answer no stream label
		// values for a detected field named like a stream label of a mapped
		// field, and (both) rename a parsed key named like a field's
		// -label-style name; the original mode's answers did not change.
		// both-stored-v1: the both mode adds the names to a log line's stored
		// stream labels before its stages, never to a parsed label.
		// both-keep-drop-v1: a keep or drop of one name of a mapped field acts
		// on that name only.
		names := "names-v2"
		switch lt.labelMode {
		case FieldMappingLabelModeAlias:
			names = "names-v2/alias-reads-v1"
		case FieldMappingLabelModeBoth:
			names = "names-v2/alias-reads-v1/both-stored-v1/both-keep-drop-v1"
		}
		parts = append(parts, "field-mapping-label-mode", lt.labelMode, lt.listing, names, p.metadataFieldMode)
	}
	return parts
}

// tenantFilterNeverMatches is a tenant-label value no request can carry (org IDs
// with a newline are refused), used where a request must see no stream.
const tenantFilterNeverMatches = "\n"

func (p *Proxy) scopedTenantParams(ctx context.Context, params url.Values) url.Values {
	routing := p.routingForContext(ctx)
	value, filtered := p.tenantLabelFilter(getOrgID(ctx), routing)
	if !filtered {
		return params
	}
	return injectTenantLabelFilter(params, routing.label, value)
}

// tenantLabelFilter is the tenant-label value a request of orgID is confined to, and whether it is confined.
func (p *Proxy) tenantLabelFilter(orgID string, routing requestRouting) (string, bool) {
	if _, mapped := routing.tenants[orgID]; (mapped && orgID != "") || routing.label == "" {
		return "", false
	}
	// Defensive twin of the admission rule: only the explicit global bypass may
	// leave a label-mode request unfiltered; anything else is confined to its org.
	if orgID == "" || isDefaultTenantAlias(orgID) || orgID == "*" {
		if p.globalTenantAllowed() {
			return "", false
		}
		// Not admitted, so it must read nothing: an empty value would match streams
		// that lack the label. A newline is rejected in every org ID, so no tenant
		// owns it.
		orgID = tenantFilterNeverMatches
	}
	return orgID, true
}

// tenantRouteKind is how an org ID reaches VictoriaLogs.
type tenantRouteKind uint8

const (
	tenantRefused tenantRouteKind = iota // not served: admission answers 403
	tenantMapped                         // AccountID/ProjectID of its tenant-map entry
	tenantNumeric                        // AccountID is the org itself, ProjectID 0
	tenantDefault                        // VictoriaLogs default tenant 0:0, on purpose
)

// tenantRoute is the outcome of resolveTenant. warn is set only on a refusal an
// operator can act on, for the one log line it earns.
type tenantRoute struct {
	kind    tenantRouteKind
	warn    tenantRefusalKind
	mapping TenantMapping
	err     *requestPolicyError
}

type tenantRefusalKind uint8

const (
	refusalQuiet        tenantRefusalKind = iota
	refusalNonCanonical                   // a number spelled other than canonically
	refusalStrict                         // strict routing: not in the tenant map
)

// reasonAndFix is the operator-facing text of a refusal log line.
func (k tenantRefusalKind) reasonAndFix() (reason, fix string) {
	if k == refusalNonCanonical {
		return "non-canonical numeric tenant; Loki treats 007 and 7 as different tenants, so it is not mapped to VictoriaLogs account 7",
			"add it to -tenant-map, or send the canonical number"
	}
	return "strict tenant routing (-tenant.numeric-passthrough=false) routes only the tenants listed in the tenant map",
		"add it to -tenant-map, or set -tenant.numeric-passthrough=true"
}

// IsCanonicalTenantNumber reports whether s is a plain decimal uint32: digits
// only, no sign, no leading zero except "0" itself, at most 4294967295. Loki
// keeps "007" and "7" as two tenants, so only this one spelling of a number may
// name the VictoriaLogs AccountID of that number.
func IsCanonicalTenantNumber(s string) bool {
	if _, err := strconv.ParseUint(s, 10, 32); err != nil {
		return false
	}
	return s == "0" || s[0] != '0'
}

// isNumericTenantLike reports the shapes strconv.Atoi used to accept: an
// optional sign followed by decimal digits only. They are refused unless
// canonical; a name such as 2024-01-01 is an ordinary unknown tenant.
func isNumericTenantLike(s string) bool {
	if s != "" && (s[0] == '+' || s[0] == '-') {
		s = s[1:]
	}
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// resolveTenant is the one place an org ID becomes a VictoriaLogs tenant. Both
// admission and the AccountID/ProjectID headers of every backend request
// (queries, tail, ruler/alerts passthrough, cold tier) read its answer, so an
// admitted org is always either routed to a tenant or deliberately the default
// tenant, and never falls through to 0:0 by accident.
func (p *Proxy) resolveTenant(orgID string, routing requestRouting) tenantRoute {
	tenantLabel := routing.label
	// With tenancy off (strict routing and nothing else configured) the header
	// was dropped and the request reads the default tenant like Loki's
	// single-tenant mode, so strict routing refuses nothing.
	strict := p.strictTenantRouting && tenantLabel == "" && !p.tenantHeaderIgnored(routing)
	// An absent org never receives a mapping's tenant headers, so a mapping under
	// the empty key never serves it: it is the default tenant where that is
	// allowed, and refused where only an explicit tenant may be served.
	if orgID == "" {
		switch {
		case tenantLabel != "" && !p.globalTenantAllowed():
			return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: "missing X-Scope-OrgID is not allowed in tenant-label mode"}}
		case strict && !p.globalTenantAllowed():
			return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: "missing X-Scope-OrgID is not allowed when -tenant.numeric-passthrough=false"}}
		}
		return tenantRoute{kind: tenantDefault}
	}
	if mapping, ok := routing.tenants[orgID]; ok {
		return tenantRoute{kind: tenantMapped, mapping: mapping}
	}
	// Explicit mappings take precedence, but label routing must not turn an
	// unmapped wildcard into an implicit authorization to query every tenant.
	if orgID == "*" {
		if p.globalTenantAllowed() {
			return tenantRoute{kind: tenantDefault}
		}
		return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: `global tenant bypass ("*") is disabled`}}
	}

	// In label-based routing mode any org ID is accepted: isolation is enforced
	// by injecting a LogsQL label filter into the query, not via AccountID headers.
	if tenantLabel != "" {
		// The default aliases carry no tenant label to filter on, so they are
		// held to the same gate as "*".
		if isDefaultTenantAlias(orgID) && !p.globalTenantAllowed() {
			return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: fmt.Sprintf("global tenant bypass (%q) is disabled", orgID)}}
		}
		// orgID is injected into LogsQL queries as a label value.
		// Reject characters that cannot be safely embedded: newlines, carriage returns, null bytes.
		for _, ch := range orgID {
			if ch == '\n' || ch == '\r' || ch == 0 {
				return tenantRoute{err: &requestPolicyError{msg: "invalid character in X-Scope-OrgID for tenant-label mode", status: http.StatusBadRequest}}
			}
		}
		return tenantRoute{kind: tenantDefault}
	}

	if isDefaultTenantAlias(orgID) {
		// Strict routing sends only mapped tenants to a VictoriaLogs account, so
		// the default tenant is reached only on purpose, like "*".
		if strict && !p.globalTenantAllowed() {
			return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: fmt.Sprintf("global tenant bypass (%q) is disabled", orgID)}}
		}
		return tenantRoute{kind: tenantDefault}
	}
	switch {
	case strict:
		return tenantRoute{
			err:  &requestPolicyError{status: http.StatusForbidden, msg: fmt.Sprintf("unknown tenant %q: -tenant.numeric-passthrough=false routes only the tenants listed in the tenant map", orgID)},
			warn: refusalStrict,
		}
	case IsCanonicalTenantNumber(orgID):
		return tenantRoute{kind: tenantNumeric}
	case isNumericTenantLike(orgID):
		return tenantRoute{
			err:  &requestPolicyError{status: http.StatusForbidden, msg: fmt.Sprintf("unknown tenant %q: numeric tenant IDs must be canonical decimal numbers up to 4294967295 (no sign, no leading zeros) unless listed in the tenant map", orgID)},
			warn: refusalNonCanonical,
		}
	}
	return tenantRoute{err: &requestPolicyError{status: http.StatusForbidden, msg: fmt.Sprintf("unknown tenant %q", orgID)}}
}

// tenantRefusedHeader is an AccountID VictoriaLogs rejects. It is set when a
// request reaches the backend with an org that admission would have refused
// (not possible through a routed handler), so the backend fails the request
// instead of reading the default tenant.
const tenantRefusedHeader = "refused"

func (p *Proxy) setResolvedTenantHeaders(req *http.Request, forwardOrg bool) {
	orgID := getOrgID(req.Context())
	if orgID == "" {
		return
	}
	if forwardOrg {
		req.Header.Set("X-Scope-OrgID", orgID)
	}
	route := p.resolveTenant(orgID, p.routingForContext(req.Context()))
	switch route.kind {
	case tenantMapped:
		req.Header.Set("AccountID", route.mapping.AccountID)
		req.Header.Set("ProjectID", route.mapping.ProjectID)
	case tenantNumeric:
		req.Header.Set("AccountID", orgID)
		req.Header.Set("ProjectID", "0")
	case tenantRefused:
		req.Header.Set("AccountID", tenantRefusedHeader)
	}
}

// forwardedIdentityHeaders is shared by dispatch, fingerprints and background
// snapshots. Explicit forwarding wins over implicitly trusted header values.
func (p *Proxy) forwardedIdentityHeaders(r *http.Request) http.Header {
	headers := make(http.Header)
	if p.metricsTrustProxyHeaders {
		for _, names := range [][]string{trustedIdentityHeaders, trustedProxyForwardHeaders} {
			for _, name := range names {
				if value := strings.TrimSpace(r.Header.Get(name)); value != "" {
					headers.Set(name, value)
				}
			}
		}
	}
	for _, name := range p.forwardHeaders {
		if value := r.Header.Get(name); value != "" {
			headers.Set(name, value)
		}
	}
	return headers
}

func (p *Proxy) scopedIndexOrg(r *http.Request, orgID string) string {
	if r == nil {
		r = &http.Request{Header: http.Header{"X-Scope-Orgid": {orgID}}}
	}
	return orgID + ":scope:" + p.fingerprintFromCtx(r.Context(), r)
}

// coldPost carries routing only. Hot-backend service credentials must never be
// copied to a separately configured cold host.
func (p *Proxy) coldPost(ctx context.Context, path string, params url.Values) (*http.Response, error) {
	routing := p.routingForContext(ctx)
	ctx = context.WithValue(ctx, requestRoutingKey{}, routing)
	params = p.withBackendTimeoutArg(ctx, path, p.scopedTenantParams(ctx, params))
	// Cold-tier fetches read the same shapes from another VictoriaLogs node and
	// go through the same heavy-query admission.
	admission, err := p.admitBackendRequest(ctx, path, params)
	if err != nil {
		return nil, err
	}
	resp, err := p.coldRouter.coldRequest(ctx, http.MethodPost, path, params, func(req *http.Request) { p.setResolvedTenantHeaders(req, true) }, p.doBackendRead)
	admission.observe(ctx, resp, err)
	if err != nil {
		admission.Release()
		return nil, err
	}
	return attachRelease(resp, admission.Release), nil
}
