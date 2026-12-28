package main

import (
	"archive/zip"
	"bytes"
	"errors"
	"io"
	"math"
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

// The bounds on an artifact. A pull request's jobs write it, so it is untrusted: it is read in memory, member by member,
// and nothing of it is unpacked to disk or run. The large files grow with the tests and are streamed: their bound is on
// what is kept (maxIdentities), and maxStream only stops an archive that would unpack without end.
const (
	mib         = 1 << 20
	maxArchive  = 32 * mib
	maxMembers  = 1000
	maxJSON     = 2 * mib
	maxSnapshot = 32 * mib // the quality snapshots, one entry per test
	maxText     = 12 * mib
	maxStream   = 256 * mib
	maxExpanded = 512 * mib
	// Go's test events and the evidence unpack to about 25 times their size.
	maxRatio     = 200
	ratioApplies = mib
)

// maxIdentities is how many tests or coverage blocks are kept, each as a few bytes. Tests lower it.
var maxIdentities = 1_000_000

type memberKind int

const (
	objectMember memberKind = iota // a small JSON object, decoded
	snapshotMember
	textMember
	streamMember
)

func limitOf(k memberKind) int64 {
	return [...]int64{objectMember: maxJSON, snapshotMember: maxSnapshot, textMember: maxText, streamMember: maxStream}[k]
}

// member names a file an artifact may hold; a name ending in * stands for summary-<set>.json and the like.
type member struct {
	name string
	kind memberKind
}

func (m member) matches(name string) bool {
	if before, after, wild := strings.Cut(m.name, "*"); wild {
		return len(name) >= len(before)+len(after) && strings.HasPrefix(name, before) && strings.HasSuffix(name, after)
	}
	return name == m.name
}

// contents is what an artifact holds: objects decoded, the rest to be opened.
type contents struct {
	objects map[string]*object
	streams map[string]*stream
}

func readArtifact(raw []byte, allowed []member) (*contents, error) {
	if len(raw) > maxArchive {
		return nil, fail("limit", "the archive is larger than %d MiB", maxArchive/mib)
	}
	// Counted before the directory is read, so that a directory of a million names is never built.
	if bytes.Count(raw, []byte("PK\x01\x02")) > maxMembers {
		return nil, fail("limit", "the archive has more than %d members", maxMembers)
	}
	archive, err := zip.NewReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil && !errors.Is(err, zip.ErrInsecurePath) {
		return nil, fail("format", "not a ZIP archive")
	}
	out := &contents{map[string]*object{}, map[string]*stream{}}
	var expanded int64
	for _, f := range archive.File {
		if path.IsAbs(f.Name) || strings.Contains(f.Name, `\`) || slices.Contains(strings.Split(f.Name, "/"), "..") {
			continue
		}
		name := path.Base(f.Name)
		at := slices.IndexFunc(allowed, func(m member) bool { return m.matches(name) })
		if at < 0 || strings.HasSuffix(f.Name, "/") {
			continue
		}
		shown, kind := allowed[at].name, allowed[at].kind
		if out.objects[name] != nil || out.streams[name] != nil {
			return nil, fail("format", "two members are named %s", shown)
		}
		size, err := byteCount(f.UncompressedSize64)
		if err != nil {
			return nil, err
		}
		packed, err := byteCount(f.CompressedSize64)
		if err != nil {
			return nil, err
		}
		if limit := limitOf(kind); size > limit {
			return nil, fail("limit", "member %s is larger than %d MiB", shown, limit/mib)
		}
		if expanded += size; expanded > maxExpanded {
			return nil, fail("limit", "the members are larger than %d MiB together", maxExpanded/mib)
		}
		if size > ratioApplies && size/maxRatio > packed {
			return nil, fail("limit", "member %s is compressed more than %d times", shown, maxRatio)
		}
		s := &stream{f, shown, size}
		if kind == textMember || kind == streamMember {
			out.streams[name] = s
			continue
		}
		o, err := s.object()
		if err != nil {
			return nil, err
		}
		out.objects[name] = o
	}
	return out, nil
}

// stream is a member that is read when it is needed, and as often.
type stream struct {
	file *zip.File
	name string
	size int64 // as its header states
}

// byteCount is a size from a ZIP header, which can state more than any file has.
func byteCount(stated uint64) (int64, error) {
	if stated > math.MaxInt64 {
		return 0, fail("limit", "a member states an impossible size")
	}
	return int64(stated), nil
}

// each calls read with the member's text. It fails when the member does not hold exactly the bytes its header
// states, whatever read made of them.
func (s *stream) each(read func(io.Reader) error) error {
	body, err := s.file.Open()
	if err != nil {
		return fail("format", "member %s cannot be unpacked", s.name)
	}
	defer body.Close()
	// One byte more than stated, so that a longer member shows; the archive reader checks length and checksum at the end.
	in := &counted{r: io.LimitReader(body, min(s.size, maxStream)+1)}
	err = read(in)
	if in.err == nil {
		_, _ = io.Copy(io.Discard, in)
	}
	if in.err != nil || in.n != s.size {
		return fail("format", "member %s is damaged", s.name)
	}
	return err
}

type counted struct {
	r   io.Reader
	n   int64
	err error // the first error other than the end
}

func (c *counted) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		c.err = err
	}
	return n, err
}

func (s *stream) object() (*object, error) {
	var data []byte
	err := s.each(func(r io.Reader) (err error) { data, err = io.ReadAll(r); return err })
	if err != nil {
		return nil, err
	}
	v, err := decode(data)
	if err != nil {
		return nil, fail("format", "member %s is not a JSON document", s.name)
	}
	o, ok := v.(*object)
	if !ok {
		return nil, fail("format", "member %s is not a JSON object", s.name)
	}
	return o, nil
}

const maxLine = 4 * mib

// lines calls each with every line of the member, without its end.
func (s *stream) lines(each func(line []byte) error) error {
	return s.each(func(r io.Reader) error {
		scan := newLines(r)
		for scan.Scan() {
			if !utf8.Valid(scan.Bytes()) {
				return fail("format", "member %s is not UTF-8 text", s.name)
			}
			if err := each(scan.Bytes()); err != nil {
				return err
			}
		}
		if scan.Err() != nil {
			return fail("limit", "member %s has a line longer than %d MiB", s.name, maxLine/mib)
		}
		return nil
	})
}
