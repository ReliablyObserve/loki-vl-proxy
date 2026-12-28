package main

import (
	"errors"
	"fmt"
	"strings"
)

// failure is an error whose text may be shown in the pull request's comment and in the public log. Its text is written
// here, from constants, limits and status codes: never from an artifact, a URL or another error's text.
type failure struct{ kind, text string }

func (f *failure) Error() string { return f.kind + ": " + f.text }

// fail makes a failure. The kinds: limit (a bound was reached), format (not what the producing job writes), api
// (GitHub did not answer), missing (a part is not there), expired (it was there: the one kind that is no fault).
func fail(kind, format string, args ...any) error {
	return &failure{kind, fmt.Sprintf(format, args...)}
}

const expired = "expired"

// asFailure is the failure inside an error. Any other error shows only its Go type.
func asFailure(err error) *failure {
	var f *failure
	if errors.As(err, &f) {
		return f
	}
	var m malformed
	if errors.As(err, &m) {
		return &failure{"format", string(m)}
	}
	for next := err; next != nil; next = errors.Unwrap(next) {
		err = next
	}
	return &failure{"internal", "unexpected " + strings.TrimPrefix(fmt.Sprintf("%T", err), "*")}
}

// unread is evidence that exists but could not be read, and the numbers the report lacks because of it.
type unread struct {
	Source   string `json:"source"`
	Artifact string `json:"artifact,omitempty"`
	Numbers  string `json:"missing_numbers"`
	Kind     string `json:"error"`
	Text     string `json:"text"`
}

func newUnread(source, artifact, numbers string, err error) unread {
	f := asFailure(err)
	return unread{source, artifact, numbers, f.kind, f.text}
}

func (u unread) String() string {
	from := u.Source
	if u.Artifact != "" {
		from += " / " + u.Artifact
	}
	return fmt.Sprintf("%s: missing %s; error %s: %s", from, u.Numbers, u.Kind, u.Text)
}

// level is the kind of the log line: expired evidence only warns.
func (u unread) level() string {
	if u.Kind == expired {
		return "warning"
	}
	return "error"
}
