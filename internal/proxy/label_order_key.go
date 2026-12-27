package proxy

import (
	"bytes"
	stdjson "encoding/json"
	"slices"
)

// A label-order key is one text for a label set that both names the set and sorts as Loki orders series (the order of
// orderedLabelSet.compare): the names in byte order, each followed by \x00, its value and \x01. A name or value byte
// below \x03 is written as \x02 and the byte, so every byte of a name or value sorts after both separators and the
// text is read back exactly (labelOrderKeyPairs). A series kept under such a key (manualSeriesSamples.OrderKey) needs
// no label map: its answer is ordered by one sort of the keys and its metric written from the key itself.

// appendLabelOrderKey appends the label-order key of labels to buf; names is scratch.
func appendLabelOrderKey(buf []byte, names []string, labels map[string]string) ([]byte, []string) {
	names = names[:0]
	for name := range labels {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		buf = appendLabelOrderKeyText(buf, name)
		buf = append(buf, 0)
		buf = appendLabelOrderKeyText(buf, labels[name])
		buf = append(buf, 1)
	}
	return buf, names
}

func appendLabelOrderKeyText(buf []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 3 {
			buf = append(buf, 2, c)
			continue
		}
		buf = append(buf, s[i])
	}
	return buf
}

// labelOrderKeyFields calls field with each name and value of a label-order key, in order (a field without an escaped
// byte is a part of key, not a copy); ok is false for a text appendLabelOrderKey does not write.
func labelOrderKeyFields(key string, field func(text string, value bool)) bool {
	value, from := false, 0
	var unescaped []byte
	escaped := false
	for i := 0; i < len(key); i++ {
		switch c := key[i]; {
		case c == 2:
			if i+1 >= len(key) || key[i+1] > 2 {
				return false
			}
			if !escaped {
				unescaped, escaped = append(unescaped[:0], key[from:i]...), true
			}
			i++
			unescaped = append(unescaped, key[i])
		case c == 0 && !value, c == 1 && value:
			text := key[from:i]
			if escaped {
				text = string(unescaped)
			}
			field(text, value)
			value, from, escaped = !value, i+1, false
		case c < 2:
			return false
		default:
			if escaped {
				unescaped = append(unescaped, c)
			}
		}
	}
	return !value && from == len(key)
}

// labelOrderKeyPairs reads a label-order key back into its names and values, in order; ok is false for a text
// appendLabelOrderKey does not write.
func labelOrderKeyPairs(key string) (pairs [][2]string, ok bool) {
	var pair [2]string
	ok = labelOrderKeyFields(key, func(text string, value bool) {
		if !value {
			pair[0] = text
			return
		}
		pair[1] = text
		pairs = append(pairs, pair)
	})
	if !ok {
		return nil, false
	}
	return pairs, true
}

// labelOrderKeyMetric is the metric a series kept under a label-order key is written with, as the answer's encoder
// writes the label map (sorted names, encoding/json's escaping).
func labelOrderKeyMetric(key string) stdjson.RawMessage {
	var held [512]byte // most metrics fit: the text is written here, then copied at its own size
	out := append(held[:0], '{')
	first := true
	if !labelOrderKeyFields(key, func(text string, value bool) {
		switch {
		case value:
			out = append(out, ':')
		case !first:
			out = append(out, ',')
		}
		first = false
		out = appendLabelOrderKeyJSONString(out, text)
	}) {
		return stdjson.RawMessage("{}")
	}
	return bytes.Clone(append(out, '}'))
}

func appendLabelOrderKeyJSONString(dst []byte, s string) []byte {
	if out, ok := appendManualJSONString(dst, s); ok {
		return out
	}
	raw, _ := stdjson.Marshal(s)
	return append(dst, raw...)
}

// labelOrderKeyLabels is the label map of a label-order key (nil for a text appendLabelOrderKey does not write).
func labelOrderKeyLabels(key string) map[string]string {
	pairs, ok := labelOrderKeyPairs(key)
	if !ok {
		return nil
	}
	labels := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		labels[pair[0]] = pair[1]
	}
	return labels
}
