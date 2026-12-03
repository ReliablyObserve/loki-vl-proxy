package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// answerCacheTTLFlag is the flag of a Loki answer class's TTL setting:
// -cache-answer-ttl-<class with dashes>.
func answerCacheTTLFlag(class string) string {
	return "cache-answer-ttl-" + strings.ReplaceAll(class, "_", "-")
}

// answerCacheTTLEnv is its environment variable, CACHE_ANSWER_TTL_<CLASS>.
func answerCacheTTLEnv(class string) string {
	return "CACHE_ANSWER_TTL_" + strings.ToUpper(class)
}

// answerCacheSettledTTLFlag is the flag of a Loki answer class's settled TTL
// setting: -cache-answer-settled-ttl-<class with dashes>.
func answerCacheSettledTTLFlag(class string) string {
	return "cache-answer-settled-ttl-" + strings.ReplaceAll(class, "_", "-")
}

// answerCacheSettledTTLEnv is its environment variable,
// CACHE_ANSWER_SETTLED_TTL_<CLASS>.
func answerCacheSettledTTLEnv(class string) string {
	return "CACHE_ANSWER_SETTLED_TTL_" + strings.ToUpper(class)
}

// answerCacheSettledDeleteQuietFlag is the flag of the delete quiet period of
// settled answers, and answerCacheSettledDeleteQuietEnv its variable.
const (
	answerCacheSettledDeleteQuietFlag = "cache-answer-settled-delete-quiet-period"
	answerCacheSettledDeleteQuietEnv  = "CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD"
)

// answerTTLSettings are the answer cache TTL settings the binary hands to the
// proxy: the near-now TTLs, the settled TTLs and the delete quiet period.
type answerTTLSettings struct {
	ttls, settled map[string]time.Duration
	deleteQuiet   time.Duration
}

// parseFlagsSecretsAndAnswerTTLs is parseFlagsAndSecrets followed by
// resolveAnswerCacheTTLs, resolveAnswerCacheSettledTTLs and
// resolveAnswerCacheSettledDeleteQuiet.
func parseFlagsSecretsAndAnswerTTLs(fs *flag.FlagSet, args []string, getenv func(string) string, secrets []secretFlag) (map[string]bool, answerTTLSettings, error) {
	var out answerTTLSettings
	explicit, err := parseFlagsAndSecrets(fs, args, getenv, secrets)
	if err != nil {
		return nil, out, err
	}
	if out.ttls, err = resolveAnswerCacheTTLs(fs, explicit, getenv); err != nil {
		return nil, out, err
	}
	if out.settled, err = resolveAnswerCacheSettledTTLs(fs, explicit, getenv, out.ttls); err != nil {
		return nil, out, err
	}
	out.deleteQuiet, err = resolveAnswerCacheSettledDeleteQuiet(fs, explicit, getenv)
	return explicit, out, err
}

// resolveAnswerCacheSettledDeleteQuiet reads the delete quiet period like the
// TTL settings (the flag wins over its variable) and refuses a value outside
// the accepted range with an error naming the flag, the variable and the
// range.
func resolveAnswerCacheSettledDeleteQuiet(fs *flag.FlagSet, explicit map[string]bool, getenv func(string) string) (time.Duration, error) {
	quiet, err := durationSetting(fs, explicit, getenv, answerCacheSettledDeleteQuietFlag, answerCacheSettledDeleteQuietEnv)
	if err != nil {
		return 0, err
	}
	if err := proxy.ValidateAnswerCacheSettledDeleteQuiet(quiet); err != nil {
		return 0, fmt.Errorf("invalid -%s=%s (env %s): %w", answerCacheSettledDeleteQuietFlag, quiet, answerCacheSettledDeleteQuietEnv, err)
	}
	return quiet, nil
}

// durationSetting reads one duration flag: a flag given on the command line
// wins, else its environment variable is applied through the flag (so the
// restart hand-over scope, which hashes the flag values, sees it).
func durationSetting(fs *flag.FlagSet, explicit map[string]bool, getenv func(string) string, name, env string) (time.Duration, error) {
	f := fs.Lookup(name)
	if f == nil {
		return 0, fmt.Errorf("flag -%s is not declared", name)
	}
	if v := strings.TrimSpace(getenv(env)); v != "" && !explicit[name] {
		if err := fs.Set(name, v); err != nil {
			return 0, fmt.Errorf("invalid %s=%q: %w", env, v, err)
		}
	}
	return f.Value.(flag.Getter).Get().(time.Duration), nil
}

// resolveAnswerCacheTTLs reads the -cache-answer-ttl-* settings: a flag given
// on the command line wins, else its environment variable is applied through
// the flag (so the restart hand-over scope, which hashes the flag values,
// sees it). Every setting is checked here, before any cache is opened: a
// negative value or one longer than the class's built-in TTL stops the start
// with an error naming the flag, the variable and the built-in TTL. Only
// non-zero settings are returned.
func resolveAnswerCacheTTLs(fs *flag.FlagSet, explicit map[string]bool, getenv func(string) string) (map[string]time.Duration, error) {
	var out map[string]time.Duration
	for _, class := range proxy.AnswerCacheTTLClasses {
		name, env := answerCacheTTLFlag(class), answerCacheTTLEnv(class)
		ttl, err := durationSetting(fs, explicit, getenv, name, env)
		if err != nil {
			return nil, err
		}
		if err := proxy.ValidateAnswerCacheTTL(class, ttl); err != nil {
			if builtin, _ := proxy.AnswerCacheTTLMax(class); ttl > builtin {
				return nil, fmt.Errorf("invalid -%s=%s (env %s): %w. To keep answers of settled windows (ended more than -%s, at least 10m, before now) longer, set -%s (env %s)",
					name, ttl, env, err, proxy.AnswerCacheSettledBoundaryFlag(class), answerCacheSettledTTLFlag(class), answerCacheSettledTTLEnv(class))
			}
			return nil, fmt.Errorf("invalid -%s=%s (env %s): %w", name, ttl, env, err)
		}
		if ttl == 0 {
			continue
		}
		if out == nil {
			out = make(map[string]time.Duration, len(proxy.AnswerCacheTTLClasses))
		}
		out[class] = ttl
	}
	return out, nil
}

// resolveAnswerCacheSettledTTLs reads the -cache-answer-settled-ttl-*
// settings like resolveAnswerCacheTTLs and checks each against its class's
// near-now TTL (shortened holds the -cache-answer-ttl-* settings): a negative
// value, one shorter than the near-now TTL or one above the ceiling stops the
// start with an error naming the flag, the variable and the bound. Only
// non-zero settings are returned.
func resolveAnswerCacheSettledTTLs(fs *flag.FlagSet, explicit map[string]bool, getenv func(string) string, shortened map[string]time.Duration) (map[string]time.Duration, error) {
	var out map[string]time.Duration
	for _, class := range proxy.AnswerCacheTTLClasses {
		name, env := answerCacheSettledTTLFlag(class), answerCacheSettledTTLEnv(class)
		ttl, err := durationSetting(fs, explicit, getenv, name, env)
		if err != nil {
			return nil, err
		}
		if err := proxy.ValidateAnswerCacheSettledTTL(class, ttl, shortened[class]); err != nil {
			return nil, fmt.Errorf("invalid -%s=%s (env %s): %w", name, ttl, env, err)
		}
		if ttl == 0 {
			continue
		}
		if out == nil {
			out = make(map[string]time.Duration, len(proxy.AnswerCacheTTLClasses))
		}
		out[class] = ttl
	}
	return out, nil
}
