package proxy

import (
	"encoding/json"
	"errors"
)

// errExactValuesBeforeMetric is the answer of a series that lists its values before its labels: VictoriaLogs writes the
// labels first, and the points are read as they come, against the series they belong to.
var errExactValuesBeforeMetric = errors.New("values before metric")

// errExactInvalidPoint is a point that is not [seconds, "text"].
var errExactInvalidPoint = errors.New("invalid point")

// readExactSeries reads one series object of a stats_query_range answer by tokens: onMetric gets its labels, then
// onPoint each point of its values as the decoder reaches it, so the series is never held as a whole (a decoded copy
// of its values was as large as its body). syntax is a JSON failure of the decoder; callback is what onMetric or
// onPoint, or a point of another shape, answered.
func readExactSeries(dec *json.Decoder, onMetric func(json.RawMessage) error, onPoint func(seconds, text string) error) (syntax, callback error) {
	if err := openJSON(dec, '{'); err != nil {
		return err, nil
	}
	seen := false
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err, nil
		}
		key, _ := tok.(string)
		switch key {
		case "metric":
			var raw json.RawMessage
			if err := dec.Decode(&raw); err != nil {
				return err, nil
			}
			if err := onMetric(raw); err != nil {
				return nil, err
			}
			seen = true
		case "values":
			if !seen {
				return nil, errExactValuesBeforeMetric
			}
			if syntax, callback = readExactPoints(dec, onPoint); syntax != nil || callback != nil {
				return syntax, callback
			}
		default:
			var skipped json.RawMessage
			if err := dec.Decode(&skipped); err != nil {
				return err, nil
			}
		}
	}
	if err := openJSON(dec, '}'); err != nil {
		return err, nil
	}
	if !seen {
		return nil, onMetric(nil) // as an empty label set reads: its own error
	}
	return nil, nil
}

// readExactPoints reads the values array of a series: [[seconds, "text"], ...]. A point's elements past the second are
// ignored, as a fixed-size array decode ignores them.
func readExactPoints(dec *json.Decoder, onPoint func(seconds, text string) error) (syntax, callback error) {
	if err := openJSON(dec, '['); err != nil {
		return err, nil
	}
	for dec.More() {
		if err := openJSON(dec, '['); err != nil {
			return err, nil
		}
		var first, second json.Token
		hasSecond := false
		var err error
		if dec.More() {
			if first, err = dec.Token(); err != nil {
				return err, nil
			}
		}
		if dec.More() {
			if second, err = dec.Token(); err != nil {
				return err, nil
			}
			hasSecond = true
		}
		for dec.More() {
			var skipped json.RawMessage
			if err := dec.Decode(&skipped); err != nil {
				return err, nil
			}
		}
		if err := openJSON(dec, ']'); err != nil {
			return err, nil
		}
		seconds, ok := first.(json.Number)
		if !ok {
			return nil, errExactInvalidPoint
		}
		text, ok := second.(string)
		if !hasSecond || !ok && second != nil {
			return nil, errExactInvalidPoint
		}
		if err := onPoint(string(seconds), text); err != nil {
			return nil, err
		}
	}
	return openJSON(dec, ']'), nil
}
