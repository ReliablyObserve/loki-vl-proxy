package main

import (
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

var errAnswerTTLStop = errors.New("stop after flag parsing")

// runAnswerTTLFlags runs the binary's flag handling and returns the answer
// class TTLs it hands to the proxy, or the start-up error.
func runAnswerTTLFlags(t *testing.T, args []string, env map[string]string) (map[string]time.Duration, error) {
	t.Helper()
	var got map[string]time.Duration
	err := run(append([]string{"-backend", "http://backend.test"}, args...), func(key string) string { return env[key] }, io.Discard,
		func(chan<- os.Signal, ...os.Signal) {},
		func(metrics.OTLPConfig, *metrics.Metrics) otlpMetricsPusher { return &fakeOTLPPusher{} },
		func(opts runtimeOptions, _ *slog.Logger, _ signalNotifier, _ otlpPusherFactory) (*runtimeState, error) {
			got = opts.proxyCfg.answerCacheTTLs
			cfg, err := buildProxyConfig(opts.proxyCfg)
			if err != nil {
				return nil, err
			}
			if !reflect.DeepEqual(cfg.AnswerCacheTTLs, got) {
				t.Fatalf("proxy config %v, runtime %v", cfg.AnswerCacheTTLs, got)
			}
			return nil, errAnswerTTLStop
		},
		func(httpServer, serverLoopOptions, *slog.Logger, func(string, ...any)) {
			t.Fatal("server loop must not start")
		},
		func(<-chan os.Signal, httpServer, time.Duration, *slog.Logger) {})
	if errors.Is(err, errAnswerTTLStop) {
		return got, nil
	}
	return nil, err
}

// conformance: cache-answer-ttl-shorten-only
func TestAnswerCacheTTLFlagsAndEnv(t *testing.T) {
	if got, err := runAnswerTTLFlags(t, nil, nil); err != nil || got != nil {
		t.Fatalf("defaults: %v %v, want no setting", got, err)
	}
	got, err := runAnswerTTLFlags(t,
		[]string{"-cache-answer-ttl-series=5s", "-cache-answer-ttl-query-range=1m", "-cache-answer-ttl-detected-field-values=0"},
		map[string]string{"CACHE_ANSWER_TTL_SERIES": "1s", "CACHE_ANSWER_TTL_VOLUME_RANGE": "3s", "CACHE_ANSWER_TTL_LABELS": ""})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]time.Duration{"series": 5 * time.Second, "query_range": time.Minute, "volume_range": 3 * time.Second}; !reflect.DeepEqual(got, want) {
		t.Fatalf("settings %v, want %v (a flag wins over its variable)", got, want)
	}
	for _, class := range proxy.AnswerCacheTTLClasses {
		builtin, _ := proxy.AnswerCacheTTLMax(class)
		name, env := answerCacheTTLFlag(class), answerCacheTTLEnv(class)
		if got, err := runAnswerTTLFlags(t, []string{"-" + name + "=" + builtin.String()}, nil); err != nil || got[class] != builtin {
			t.Fatalf("-%s at the built-in %s: %v %v", name, builtin, got, err)
		}
		for _, tc := range []struct {
			args []string
			env  map[string]string
		}{
			{[]string{"-" + name + "=" + (builtin + time.Second).String()}, nil},
			{[]string{"-" + name + "=-1s"}, nil},
			{nil, map[string]string{env: (builtin + time.Second).String()}},
		} {
			_, err := runAnswerTTLFlags(t, tc.args, tc.env)
			if err == nil {
				t.Fatalf("%v %v accepted", tc.args, tc.env)
			}
			for _, part := range []string{"-" + name, env, builtin.String()} {
				if !strings.Contains(err.Error(), part) {
					t.Fatalf("%v %v: error %q does not name %q", tc.args, tc.env, err, part)
				}
			}
		}
	}
	if _, err := runAnswerTTLFlags(t, nil, map[string]string{"CACHE_ANSWER_TTL_QUERY": "soon"}); err == nil || !strings.Contains(err.Error(), "CACHE_ANSWER_TTL_QUERY") {
		t.Fatalf("an unparsable variable: %v", err)
	}
}

// A setting given by its variable changes the restart hand-over scope like
// one given by its flag, so memory-only answers stored under another TTL are
// not restored.
//
// conformance: cache-answer-ttl-shorten-only, cache-restart-handover
func TestAnswerCacheTTLChangesTheHandoverScope(t *testing.T) {
	flags := func(args []string, env map[string]string) *flag.FlagSet {
		fs := handoverScopeFlags(t)
		for _, class := range proxy.AnswerCacheTTLClasses {
			fs.Duration(answerCacheTTLFlag(class), 0, "")
		}
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		explicit := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
		if _, err := resolveAnswerCacheTTLs(fs, explicit, func(key string) string { return env[key] }); err != nil {
			t.Fatal(err)
		}
		return fs
	}
	env := envConfig{backendURL: "http://vl:9428"}
	base := cacheHandoverScope(flags(nil, nil), env, time.Second, 0)
	byFlag := cacheHandoverScope(flags([]string{"-cache-answer-ttl-series=5s"}, nil), env, time.Second, 0)
	byEnv := cacheHandoverScope(flags(nil, map[string]string{"CACHE_ANSWER_TTL_SERIES": "5s"}), env, time.Second, 0)
	if base == "" || byFlag == base || byEnv != byFlag {
		t.Fatalf("scope unset %q, flag %q, env %q", base, byFlag, byEnv)
	}
}

// runAnswerSettledTTLFlags runs the binary's flag handling and returns the
// settled TTLs it hands to the proxy, or the start-up error.
func runAnswerSettledTTLFlags(t *testing.T, args []string, env map[string]string) (map[string]time.Duration, error) {
	t.Helper()
	var got map[string]time.Duration
	err := run(append([]string{"-backend", "http://backend.test"}, args...), func(key string) string { return env[key] }, io.Discard,
		func(chan<- os.Signal, ...os.Signal) {},
		func(metrics.OTLPConfig, *metrics.Metrics) otlpMetricsPusher { return &fakeOTLPPusher{} },
		func(opts runtimeOptions, _ *slog.Logger, _ signalNotifier, _ otlpPusherFactory) (*runtimeState, error) {
			got = opts.proxyCfg.answerCacheSettledTTLs
			cfg, err := buildProxyConfig(opts.proxyCfg)
			if err != nil {
				return nil, err
			}
			if !reflect.DeepEqual(cfg.AnswerCacheSettledTTLs, got) {
				t.Fatalf("proxy config %v, runtime %v", cfg.AnswerCacheSettledTTLs, got)
			}
			return nil, errAnswerTTLStop
		},
		func(httpServer, serverLoopOptions, *slog.Logger, func(string, ...any)) {
			t.Fatal("server loop must not start")
		},
		func(<-chan os.Signal, httpServer, time.Duration, *slog.Logger) {})
	if errors.Is(err, errAnswerTTLStop) {
		return got, nil
	}
	return nil, err
}

// The settled TTL of every class by flag and by variable: accepted from the
// near-now TTL up to the ceiling, refused below it (also below a shortened
// near-now TTL), above the ceiling and when negative, with an error naming
// the flag, the variable and the bound. The flag wins over its variable. A
// near-now value longer than the built-in TTL is still refused, and its error
// names the settled flag.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLFlagsAndEnv(t *testing.T) {
	if got, err := runAnswerSettledTTLFlags(t, nil, nil); err != nil || got != nil {
		t.Fatalf("defaults: %v %v, want no setting", got, err)
	}
	got, err := runAnswerSettledTTLFlags(t,
		[]string{"-cache-answer-settled-ttl-series=5m", "-cache-answer-settled-ttl-detected-fields=15m", "-cache-answer-settled-ttl-query=0"},
		map[string]string{"CACHE_ANSWER_SETTLED_TTL_SERIES": "1h", "CACHE_ANSWER_SETTLED_TTL_VOLUME": "2h", "CACHE_ANSWER_SETTLED_TTL_LABELS": ""})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]time.Duration{"series": 5 * time.Minute, "detected_fields": 15 * time.Minute, "volume": 2 * time.Hour}; !reflect.DeepEqual(got, want) {
		t.Fatalf("settings %v, want %v (a flag wins over its variable)", got, want)
	}
	for _, class := range proxy.AnswerCacheTTLClasses {
		builtin, _ := proxy.AnswerCacheTTLMax(class)
		name, env := answerCacheSettledTTLFlag(class), answerCacheSettledTTLEnv(class)
		for _, ok := range []time.Duration{builtin, proxy.AnswerCacheSettledTTLCeiling} {
			if got, err := runAnswerSettledTTLFlags(t, []string{"-" + name + "=" + ok.String()}, nil); err != nil || got[class] != ok {
				t.Fatalf("-%s=%s: %v %v", name, ok, got, err)
			}
		}
		for _, tc := range []struct {
			args  []string
			env   map[string]string
			bound string
		}{
			{[]string{"-" + name + "=" + (builtin - time.Second).String()}, nil, builtin.String()},
			{[]string{"-" + name + "=-1s"}, nil, "must be >= 0"},
			{nil, map[string]string{env: (proxy.AnswerCacheSettledTTLCeiling + time.Second).String()}, "168h0m0s"},
			{[]string{"-" + answerCacheTTLFlag(class) + "=" + (builtin / 2).String(), "-" + name + "=" + (builtin / 4).String()}, nil, (builtin / 2).String()},
		} {
			_, err := runAnswerSettledTTLFlags(t, tc.args, tc.env)
			if err == nil {
				t.Fatalf("%v %v accepted", tc.args, tc.env)
			}
			for _, part := range []string{"-" + name, env, tc.bound} {
				if !strings.Contains(err.Error(), part) {
					t.Fatalf("%v %v: error %q does not name %q", tc.args, tc.env, err, part)
				}
			}
		}
		// The near-now setting stays shorten-only, and its refusal points to
		// the settled flag.
		_, err := runAnswerSettledTTLFlags(t, []string{"-" + answerCacheTTLFlag(class) + "=" + (builtin + time.Minute).String()}, nil)
		if err == nil || !strings.Contains(err.Error(), "can only be shortened") || !strings.Contains(err.Error(), "-"+name) || !strings.Contains(err.Error(), env) {
			t.Fatalf("-%s above the built-in: %v", answerCacheTTLFlag(class), err)
		}
	}
	if _, err := runAnswerSettledTTLFlags(t, nil, map[string]string{"CACHE_ANSWER_SETTLED_TTL_QUERY": "later"}); err == nil || !strings.Contains(err.Error(), "CACHE_ANSWER_SETTLED_TTL_QUERY") {
		t.Fatalf("an unparsable variable: %v", err)
	}
}

// A settled TTL given by its variable changes the restart hand-over scope
// like one given by its flag.
//
// conformance: cache-answer-settled-ttl, cache-restart-handover
func TestAnswerCacheSettledTTLChangesTheHandoverScope(t *testing.T) {
	flags := func(args []string, env map[string]string) *flag.FlagSet {
		fs := handoverScopeFlags(t)
		for _, class := range proxy.AnswerCacheTTLClasses {
			fs.Duration(answerCacheTTLFlag(class), 0, "")
			fs.Duration(answerCacheSettledTTLFlag(class), 0, "")
		}
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		explicit := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
		getenv := func(key string) string { return env[key] }
		ttls, err := resolveAnswerCacheTTLs(fs, explicit, getenv)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := resolveAnswerCacheSettledTTLs(fs, explicit, getenv, ttls); err != nil {
			t.Fatal(err)
		}
		return fs
	}
	env := envConfig{backendURL: "http://vl:9428"}
	base := cacheHandoverScope(flags(nil, nil), env, time.Second, 0)
	byFlag := cacheHandoverScope(flags([]string{"-cache-answer-settled-ttl-series=1h"}, nil), env, time.Second, 0)
	byEnv := cacheHandoverScope(flags(nil, map[string]string{"CACHE_ANSWER_SETTLED_TTL_SERIES": "1h"}), env, time.Second, 0)
	if base == "" || byFlag == base || byEnv != byFlag {
		t.Fatalf("scope unset %q, flag %q, env %q", base, byFlag, byEnv)
	}
}

// runAnswerSettledDeleteQuiet runs the binary's flag handling and returns the
// delete quiet period it hands to the proxy, or the start-up error.
func runAnswerSettledDeleteQuiet(t *testing.T, args []string, env map[string]string) (time.Duration, error) {
	t.Helper()
	var got time.Duration
	err := run(append([]string{"-backend", "http://backend.test"}, args...), func(key string) string { return env[key] }, io.Discard,
		func(chan<- os.Signal, ...os.Signal) {},
		func(metrics.OTLPConfig, *metrics.Metrics) otlpMetricsPusher { return &fakeOTLPPusher{} },
		func(opts runtimeOptions, _ *slog.Logger, _ signalNotifier, _ otlpPusherFactory) (*runtimeState, error) {
			got = opts.proxyCfg.answerCacheSettledDeleteQuiet
			cfg, err := buildProxyConfig(opts.proxyCfg)
			if err != nil {
				return nil, err
			}
			if cfg.AnswerCacheSettledDeleteQuiet != got {
				t.Fatalf("proxy config %s, runtime %s", cfg.AnswerCacheSettledDeleteQuiet, got)
			}
			return nil, errAnswerTTLStop
		},
		func(httpServer, serverLoopOptions, *slog.Logger, func(string, ...any)) {
			t.Fatal("server loop must not start")
		},
		func(<-chan os.Signal, httpServer, time.Duration, *slog.Logger) {})
	if errors.Is(err, errAnswerTTLStop) {
		return got, nil
	}
	return 0, err
}

// The delete quiet period by flag and by variable: the 1h default, values
// from 1m to 168h accepted, the flag wins over its variable, and values
// outside the range or that do not parse refused with an error naming the
// flag, the variable and the range.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledDeleteQuietFlagAndEnv(t *testing.T) {
	for _, tc := range []struct {
		args []string
		env  map[string]string
		want time.Duration
	}{
		{nil, nil, time.Hour},
		{[]string{"-cache-answer-settled-delete-quiet-period=30m"}, nil, 30 * time.Minute},
		{nil, map[string]string{"CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD": "6h"}, 6 * time.Hour},
		{[]string{"-cache-answer-settled-delete-quiet-period=1m"}, map[string]string{"CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD": "6h"}, time.Minute},
		{[]string{"-cache-answer-settled-delete-quiet-period=168h"}, nil, 168 * time.Hour},
	} {
		if got, err := runAnswerSettledDeleteQuiet(t, tc.args, tc.env); err != nil || got != tc.want {
			t.Fatalf("%v %v: %s %v, want %s", tc.args, tc.env, got, err, tc.want)
		}
	}
	for _, tc := range []struct {
		args []string
		env  map[string]string
		want []string
	}{
		{[]string{"-cache-answer-settled-delete-quiet-period=30s"}, nil, []string{"-cache-answer-settled-delete-quiet-period", "CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD", "from 1m0s to 168h0m0s"}},
		{[]string{"-cache-answer-settled-delete-quiet-period=0"}, nil, []string{"-cache-answer-settled-delete-quiet-period", "from 1m0s to 168h0m0s"}},
		{[]string{"-cache-answer-settled-delete-quiet-period=-1h"}, nil, []string{"-cache-answer-settled-delete-quiet-period", "from 1m0s to 168h0m0s"}},
		{nil, map[string]string{"CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD": "169h"}, []string{"-cache-answer-settled-delete-quiet-period", "CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD", "from 1m0s to 168h0m0s"}},
		{nil, map[string]string{"CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD": "1d"}, []string{"CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD"}},
		{[]string{"-cache-answer-settled-delete-quiet-period=soon"}, nil, []string{"-cache-answer-settled-delete-quiet-period"}},
	} {
		_, err := runAnswerSettledDeleteQuiet(t, tc.args, tc.env)
		if err == nil {
			t.Fatalf("%v %v accepted", tc.args, tc.env)
		}
		for _, part := range tc.want {
			if !strings.Contains(err.Error(), part) {
				t.Fatalf("%v %v: error %q does not name %q", tc.args, tc.env, err, part)
			}
		}
	}
}
