package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"unicode"
	"unicode/utf8"
)

// The functions below read text as the Python scripts this command replaces read it, so an input that reached an
// answer there reaches the same one here.

var universalNewlines = strings.NewReplacer("\r\n", "\n", "\r", "\n")

// decodeText is UTF-8 text with CRLF and CR read as LF. Bytes that are not UTF-8 are an error.
func decodeText(b []byte) (string, error) {
	if !utf8.Valid(b) {
		return "", errors.New("not valid UTF-8")
	}
	return universalNewlines.Replace(string(b)), nil
}

func readText(path string) (string, error) {
	b, err := os.ReadFile(path) //nolint:gosec // paths are this checkout's files and files the run made
	if err != nil {
		return "", err
	}
	text, err := decodeText(b)
	if err != nil {
		return "", fmt.Errorf("%s: %w", path, err)
	}
	return text, nil
}

// appendText adds text to a file the runner collects, such as $GITHUB_OUTPUT.
func appendText(path, text string) (err error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o666) //nolint:gosec
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}()
	_, err = f.WriteString(text)
	return err
}

// isSpace is Python's str.isspace: Unicode white space and the four information separators.
func isSpace(r rune) bool { return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f) }

func strip(s string) string { return strings.TrimFunc(s, isSpace) }

// words is str.split() joined with single spaces: an error message on one line.
func words(s string) string { return strings.Join(strings.FieldsFunc(s, isSpace), " ") }

// listedLines are the non-blank lines of a file list, stripped, split where str.splitlines splits.
func listedLines(s string) []string {
	var out []string
	for _, line := range strings.FieldsFunc(s, func(r rune) bool {
		return strings.ContainsRune("\n\r\v\f\x1c\x1d\x1e\u0085\u2028\u2029", r)
	}) {
		if line = strip(line); line != "" {
			out = append(out, line)
		}
	}
	return out
}

func nonEmptyLines(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if line != "" {
			out = append(out, line)
		}
	}
	return out
}

// asciiLower lowers a GitHub login. Logins are ASCII; any other character stays, so such a login matches no name.
func asciiLower(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, s)
}

// short is the first n characters of a commit id.
func short(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
