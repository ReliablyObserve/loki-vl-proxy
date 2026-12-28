package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"
)

func table(columns []string, rows [][]string) []string {
	out := []string{tableRow(columns), "|" + strings.Repeat("---|", len(columns))}
	for _, r := range rows {
		out = append(out, tableRow(r))
	}
	return out
}

func tableRow(row []string) string { return "| " + strings.Join(row, " | ") + " |" }

// shortTable shows the first rows of a table and says how many there are.
func shortTable(columns []string, rows [][]string) []string {
	const most = 20
	return append(table(columns, first(rows, most)), "", fmt.Sprintf("Showing %d/%d rows.", min(most, len(rows)), len(rows)))
}

func fold(title string, lines []string) []string {
	return slices.Concat([]string{"<details><summary>" + title + "</summary>", ""}, lines, []string{"", "</details>", ""})
}

var (
	noValue     = map[string]bool{"": true, "unavailable": true, "n/a": true, "—": true, "-": true, "not recorded": true}
	showingRows = regexp.MustCompile(`^Showing (\d+)/(\d+) rows\.$`)
	cellParts   = regexp.MustCompile(` / | → `)
)

// hasValue: a data cell of the row says something; the first cell only names the row.
func hasValue(row string) bool {
	parts := splitRow(strings.TrimSpace(row))
	for _, c := range parts[min(2, len(parts)):max(2, len(parts)-1)] {
		for _, part := range cellParts.Split(strings.TrimSpace(c), -1) {
			if !noValue[strings.TrimSpace(part)] {
				return true
			}
		}
	}
	return false
}

// splitRow splits at the pipes that are not escaped.
func splitRow(row string) []string {
	var out []string
	from := 0
	for i := 0; i < len(row); i++ {
		if row[i] == '|' && (i == 0 || row[i-1] != '\\') {
			out = append(out, row[from:i])
			from = i + 1
		}
	}
	return append(out, row[from:])
}

// prune drops the table rows without a value and the tables left without rows, and counts the rows it keeps. A
// "Showing" line that follows its table is corrected, or goes with it.
func prune(lines []string) (kept []string, rows int) {
	lines = slices.Clone(lines)
	var out []string
	for i := 0; i < len(lines); {
		if !strings.HasPrefix(lines[i], "|") {
			out = append(out, lines[i])
			i++
			continue
		}
		end := i
		for end < len(lines) && strings.HasPrefix(lines[end], "|") {
			end++
		}
		head := min(i+2, end)
		body := lines[head:end]
		var good []string
		for _, row := range body {
			if hasValue(row) {
				good = append(good, row)
			}
		}
		note := end
		if end+1 < len(lines) && lines[end] == "" {
			note++
		}
		showing := note < len(lines) && showingRows.MatchString(lines[note])
		if len(good) > 0 {
			out = append(append(out, lines[i:head]...), good...)
			rows += len(good)
			if showing && len(good) != len(body) {
				lines[note] = fmt.Sprintf("Showing %d/%d rows with a value.", len(good), len(good))
			}
		} else if showing {
			end = note + 1
		}
		i = end
	}
	for _, line := range out {
		if line == "" && (len(kept) == 0 || kept[len(kept)-1] == "") {
			continue
		}
		kept = append(kept, line)
	}
	if len(kept) > 0 && kept[len(kept)-1] == "" {
		kept = kept[:len(kept)-1]
	}
	return kept, rows
}

// maxComment is GitHub's limit for the body of a comment.
const maxComment = 65536

func commentLength(s string) int { return len(utf16.Encode([]rune(s))) }

// shorten cuts a report that is too long for a comment: after a whole line, with every open section closed, and with
// a last line that says so. What matters most stands first.
func shorten(body, artifact string) string {
	if commentLength(body) <= maxComment {
		return body
	}
	const closing = "\n</details>\n"
	notice := "\n**This report was cut to the length GitHub allows for a comment.** The whole report is " + artifact + ".\n"
	budget := maxComment - commentLength(notice)
	var out strings.Builder
	used, open := 0, 0
	for line := range strings.Lines(body) {
		depth := open + strings.Count(line, "<details>") - strings.Count(line, "</details>")
		size := commentLength(line)
		if used+size+max(depth, open)*len(closing) > budget {
			break
		}
		out.WriteString(line)
		used, open = used+size, depth
	}
	out.WriteString(strings.Repeat(closing, open))
	return out.String() + notice
}
