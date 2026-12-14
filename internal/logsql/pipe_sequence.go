package logsql

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// PipeSequence is an immutable compiled family of equivalent top-level pipe
// sequences. Its parsed nodes are private and are never handed to a caller.
type PipeSequence struct {
	literal  string
	variants [][]Pipe
}

// CompilePipeSequence compiles the literal pipe sequence, its printed form
// and the pipes of each equivalent query. Query filters are ignored.
func CompilePipeSequence(literal string, equivalents ...string) (*PipeSequence, error) {
	if !strings.HasPrefix(strings.TrimSpace(literal), "|") {
		return nil, fmt.Errorf("pipe sequence must begin with a pipe")
	}
	s := &PipeSequence{literal: literal}
	texts := append([]string{"* " + literal}, equivalents...)
	for i := 0; i < len(texts); i++ {
		text := texts[i]
		if slices.Contains(texts[:i], text) {
			continue
		}
		q, err := Parse(text)
		if err != nil {
			return nil, err
		}
		if len(q.Pipes) == 0 {
			return nil, fmt.Errorf("pipe sequence has no pipes")
		}
		if i == 0 {
			// Reuse the literal's parse to recognize the planner's spelling.
			// A mix of literal and printed pipes must count as two matches.
			texts = append(texts, q.String())
		}
		duplicate := false
		for _, known := range s.variants {
			duplicate = duplicate || reflect.DeepEqual(known, q.Pipes)
		}
		if !duplicate {
			s.variants = append(s.variants, q.Pipes)
		}
	}
	return s, nil
}

// PipeSequenceLocation describes one unambiguous top-level sequence. Base and
// Rest exclude the matched pipes; Prefix preserves the original bytes before
// a literal match. A canonical match instead uses Base when replacing pipes.
// BoundaryText and BoundaryAfter locate the end of the sequence and optionally
// one adjacent pipe selected by the caller's typed predicate. No AST is retained.
type PipeSequenceLocation struct {
	Base, Prefix, Rest      string
	BoundaryText            string
	BoundaryAfter, Sequence int
	Canonical               bool
}

// LocatePipeSequence recognizes exactly one complete sequence. Equivalent
// variants at the same position count once; matches at two positions are
// ambiguous. Quoted text, nested queries and unknown pipes cannot stand in for
// a typed top-level pipe. adjacent is used only during this call, never stored.
func LocatePipeSequence(text string, sequences []*PipeSequence, adjacent func(Pipe) bool) (PipeSequenceLocation, bool) {
	for _, sequence := range sequences {
		if sequence == nil || sequence.literal == "" {
			continue
		}
		at := strings.Index(text, sequence.literal)
		if at < 0 || strings.Count(text, sequence.literal) != 1 {
			continue
		}
		// Splitting the query is sound only when these bytes are a complete
		// top-level sequence in the original token stream. Parsing each side
		// separately would otherwise accept commented pipes or discard tokens
		// extending the last matched pipe.
		start := at + strings.Index(sequence.literal, "|")
		if !completeSequenceSpan(text, start, at+len(sequence.literal)) {
			continue
		}
		base, err := Parse(strings.TrimSpace(text[:at]))
		if err != nil {
			continue
		}
		rest, err := Parse("*" + text[at+len(sequence.literal):])
		if err != nil {
			continue
		}
		pipes := append(append(append([]Pipe(nil), base.Pipes...), sequence.variants[0]...), rest.Pipes...)
		first, _, index, count := findPipeSequence(pipes, sequences)
		if count != 1 || first != len(base.Pipes) {
			continue
		}
		after := at + len(sequence.literal)
		if len(rest.Pipes) > 0 && adjacent != nil && adjacent(rest.Pipes[0]) {
			tail := text[after:]
			pipe := firstSequencePipe(tail)
			next := firstSequencePipe(tail[pipe+1:])
			if next < 0 {
				after = len(text)
			} else {
				after += pipe + 1 + next
			}
		}
		return PipeSequenceLocation{Base: strings.TrimSpace(text[:at]), Prefix: text[:at], Rest: text[at+len(sequence.literal):], BoundaryText: text, BoundaryAfter: after, Sequence: index}, true
	}
	q, err := Parse(text)
	if err != nil {
		return PipeSequenceLocation{}, false
	}
	first, end, index, count := findPipeSequence(q.Pipes, sequences)
	if count != 1 {
		return PipeSequenceLocation{}, false
	}
	base := (&Query{Filter: q.Filter, Pipes: q.Pipes[:first]}).String()
	rest := (&Query{Pipes: q.Pipes[end:]}).String()[1:]
	boundary := end
	if boundary < len(q.Pipes) && adjacent != nil && adjacent(q.Pipes[boundary]) {
		boundary++
	}
	head := (&Query{Filter: q.Filter, Pipes: q.Pipes[:boundary]}).String()
	tail := (&Query{Pipes: q.Pipes[boundary:]}).String()[1:]
	return PipeSequenceLocation{Base: base, Rest: rest, BoundaryText: head + tail, BoundaryAfter: len(head), Sequence: index, Canonical: true}, true
}

func completeSequenceSpan(text string, start, end int) bool {
	s := NewScanner(text)
	depth, found := 0, false
	for {
		tok := s.Next()
		if tok.Typ == TokError {
			return false
		}
		if found && s.start >= end {
			return depth == 0 && (tok.Typ == TokPipe || tok.Typ == TokEOF)
		}
		if s.start > start && !found || s.start < end && s.end > end {
			return false
		}
		if s.start == start {
			if tok.Typ != TokPipe || depth != 0 {
				return false
			}
			found = true
		}
		switch tok.Typ {
		case TokEOF:
			return false
		case TokLParen, TokLBrace, TokLBracket:
			depth++
		case TokRParen, TokRBrace, TokRBracket:
			depth--
			if depth < 0 {
				return false
			}
		}
	}
}

func findPipeSequence(pipes []Pipe, sequences []*PipeSequence) (first, end, index, count int) {
	for at := range pipes {
		matched := false
		for i, sequence := range sequences {
			if sequence == nil {
				continue
			}
			for _, pattern := range sequence.variants {
				if len(pattern) > len(pipes)-at || !reflect.DeepEqual(pipes[at], pattern[0]) || !reflect.DeepEqual(pipes[at:at+len(pattern)], pattern) {
					continue
				}
				if !matched {
					first, end, index, count = at, at+len(pattern), i, count+1
					matched = true
				}
			}
		}
	}
	return
}

func firstSequencePipe(text string) int {
	s := NewScanner(text)
	depth := 0
	for {
		switch s.Next().Typ {
		case TokEOF, TokError:
			return -1
		case TokLParen, TokLBrace, TokLBracket:
			depth++
		case TokRParen, TokRBrace, TokRBracket:
			depth--
		case TokPipe:
			if depth == 0 {
				return s.start
			}
		}
	}
}
