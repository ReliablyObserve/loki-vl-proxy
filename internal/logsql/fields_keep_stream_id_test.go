package logsql

import "testing"

// conformance: semantics/unwrap-conversion-error-keep-and-pattern
func TestFieldsKeepStreamID(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		ok       bool
	}{
		{`app:="a" | unpack_json | fields _time, _msg, _stream, app, duration_ms | filter duration_ms:*`, `app:="a" | unpack_json | fields _time, _msg, _stream, _stream_id, app, duration_ms | filter duration_ms:*`, true},
		{`app:="a" | fields _time, _msg, _stream, app`, `app:="a" | fields _time, _msg, _stream, _stream_id, app`, true},
		// Two keep stages: both pipes keep the id.
		{`app:="a" | fields _time, _msg, _stream, a, b | unpack_json | fields _time, _msg, _stream, a`, `app:="a" | fields _time, _msg, _stream, _stream_id, a, b | unpack_json | fields _time, _msg, _stream, _stream_id, a`, true},
		// A pipe character inside a later pipe's text is not a pipe.
		{`app:="a" | fields _time, _msg, _stream, a | extract_regexp "(?P<ip>a|b)"`, `app:="a" | fields _time, _msg, _stream, _stream_id, a | extract_regexp "(?P<ip>a|b)"`, true},
		// Already kept, no _stream kept, no fields pipe, a query that does not parse.
		{`app:="a" | fields _time, _msg, _stream, _stream_id, a`, ``, false},
		{`app:="a" | fields a, b`, ``, false},
		{`app:="a" | unpack_json | stats count()`, ``, false},
		{`app:="a" | extract_regexp "(?P<ip>.+`, ``, false},
	} {
		got, ok := FieldsKeepStreamID(tc.in)
		if ok != tc.ok || ok && got != tc.want || !ok && got != tc.in {
			t.Errorf("FieldsKeepStreamID(%q) = %q, %v; want %q, %v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

// FuzzFieldsKeepStreamID: the rewrite terminates on any text; when it applies, the text reads back with as many
// pipes and keeps _stream_id; otherwise it is the input.
func FuzzFieldsKeepStreamID(f *testing.F) {
	f.Add(`app:="a" | unpack_json | fields _time, _msg, _stream, app | filter app:*`)
	f.Add(`app:="a" | fields _time, _msg, _stream, _stream_id`)
	f.Add(`* | fields a`)
	f.Fuzz(func(t *testing.T, in string) {
		got, ok := FieldsKeepStreamID(in)
		if !ok {
			if got != in {
				t.Fatalf("not applied but changed: %q -> %q", in, got)
			}
			return
		}
		a, errA := Parse(in)
		b, errB := Parse(got)
		if errA != nil || errB != nil || len(a.Pipes) != len(b.Pipes) {
			t.Fatalf("%q -> %q: pipes differ", in, got)
		}
		kept := false
		for _, p := range b.Pipes {
			if f, isFields := p.(PipeFields); isFields {
				for _, l := range f.Labels {
					kept = kept || l == "_stream_id"
				}
			}
		}
		if !kept {
			t.Fatalf("%q -> %q: _stream_id not kept", in, got)
		}
	})
}
