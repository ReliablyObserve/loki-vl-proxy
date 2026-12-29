package main

import (
	"errors"
	"math/big"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

// What the Python script read with Path.read_text(), str.splitlines(), os.path.normpath and int(), spelled out once
// so every other file reads text the way the script did.

// readText is Path.read_text(errors="replace"): universal newlines (a lone CR and CRLF become LF).
func readText(path string) (string, error) { return readTextIn("", path) }

// readTextIn is readText for a file below base; a link inside base may point anywhere inside base.
func readTextIn(base, path string) (string, error) {
	b, err := readAt(base, path)
	if err != nil {
		return "", err
	}
	return pyre.Text(b), nil
}

// readStrict is Path.read_text() with the default strict decoding: invalid UTF-8 is an error.
func readStrict(path string) (string, error) {
	b, err := readAt("", path)
	if err != nil {
		return "", err
	}
	if !utf8.Valid(b) {
		return "", errors.New("invalid UTF-8")
	}
	return pyre.UniversalNewlines(string(b)), nil
}

// splitLines is str.splitlines(): LF, CR, CRLF, VT, FF, FS, GS, RS, NEL, LS and PS end a line.
func splitLines(s string) []string {
	var lines []string
	start := 0
	for i := 0; i < len(s); {
		r, w := utf8.DecodeRuneInString(s[i:])
		switch r {
		case '\n', '\v', '\f', 0x1c, 0x1d, 0x1e, 0x85, 0x2028, 0x2029:
			lines = append(lines, s[start:i])
			i += w
			start = i
		case '\r':
			lines = append(lines, s[start:i])
			i += w
			if i < len(s) && s[i] == '\n' {
				i++
			}
			start = i
		default:
			i += w
		}
	}
	if start < len(s) {
		lines = append(lines, s[start:])
	}
	return lines
}

// pyDigitProperty reports the characters whose str.isdigit() is true but that are not decimal digits (superscripts,
// subscripts and enclosed digits); int() refuses them.
func pyDigitProperty(r rune) bool {
	switch {
	case r == 0xb2, r == 0xb3, r == 0xb9, r == 0x2070, r >= 0x2074 && r <= 0x2079, r >= 0x2080 && r <= 0x2089,
		r >= 0x2460 && r <= 0x2468, r >= 0x2474 && r <= 0x247c, r >= 0x2488 && r <= 0x2490,
		r == 0x24ea, r >= 0x24f5 && r <= 0x24fd, r == 0x24ff, r >= 0x2776 && r <= 0x277e,
		r >= 0x2780 && r <= 0x2788, r >= 0x278a && r <= 0x2792:
		return true
	}
	return false
}

// pyIsDigit is str.isdigit() (non-empty).
func pyIsDigit(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !unicode.Is(unicode.Nd, r) && !pyDigitProperty(r) {
			return false
		}
	}
	return true
}

// digitValue is the value of a decimal digit character of any script (runs of ten, possibly joined).
func digitValue(r rune) int {
	z := r
	for unicode.Is(unicode.Nd, z-1) {
		z--
	}
	return int(r-z) % 10
}

// pyInt is int(s) for a string of digits: the decimal digits of any script, ValueError otherwise.
func pyInt(s string) (*big.Int, error) {
	n := new(big.Int)
	ten := big.NewInt(10)
	if s == "" {
		return nil, errors.New("empty")
	}
	for _, r := range s {
		if !unicode.Is(unicode.Nd, r) {
			return nil, errors.New("not a decimal digit")
		}
		n.Mul(n, ten)
		n.Add(n, big.NewInt(int64(digitValue(r))))
	}
	return n, nil
}

// normpath is os.path.normpath for POSIX paths.
func normpath(p string) string {
	if p == "" {
		return "."
	}
	initial := 0
	if strings.HasPrefix(p, "/") {
		initial = 1
		if strings.HasPrefix(p, "//") && !strings.HasPrefix(p, "///") {
			initial = 2
		}
	}
	var comps []string
	for _, c := range strings.Split(p, "/") {
		if c == "" || c == "." {
			continue
		}
		if c != ".." || (initial == 0 && len(comps) == 0) || (len(comps) > 0 && comps[len(comps)-1] == "..") {
			comps = append(comps, c)
		} else if len(comps) > 0 {
			comps = comps[:len(comps)-1]
		}
	}
	out := strings.Repeat("/", initial) + strings.Join(comps, "/")
	if out == "" {
		return "."
	}
	return out
}

// joinPath is os.path.join(a, b).
func joinPath(a, b string) string {
	switch {
	case strings.HasPrefix(b, "/"):
		return b
	case a == "" || strings.HasSuffix(a, "/"):
		return a + b
	}
	return a + "/" + b
}

// pyParts is Path(p).parts for a POSIX path.
func pyParts(p string) []string {
	var parts []string
	if strings.HasPrefix(p, "/") {
		parts = append(parts, "/")
	}
	for _, c := range strings.Split(p, "/") {
		if c != "" && c != "." {
			parts = append(parts, c)
		}
	}
	return parts
}

// comparePathParts orders two absolute paths the way Python orders Path objects: component by component.
func comparePathParts(a, b string) int {
	x, y := strings.Split(a, "/"), strings.Split(b, "/")
	for i := 0; i < len(x) && i < len(y); i++ {
		if c := strings.Compare(x[i], y[i]); c != 0 {
			return c
		}
	}
	switch {
	case len(x) < len(y):
		return -1
	case len(x) > len(y):
		return 1
	}
	return 0
}

// isPathUnder is `base == p or base in p.parents` for resolved absolute paths.
func isPathUnder(p, base string) bool {
	return p == base || strings.HasPrefix(p, strings.TrimRight(base, "/")+"/")
}

func pyStrip(s string) string   { return pyre.Strip(s) }
func pySplit(s string) []string { return pyre.Fields(s) }
