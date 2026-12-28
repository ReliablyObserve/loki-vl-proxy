package judge

import "fmt"

// Counts is the distribution of the rows of one mode over the bands.
type Counts struct {
	Rows, Below, Close, Between, Above int
}

// Green is the rows below Loki or within the noise of it.
func (c Counts) Green() int { return c.Below + c.Close }

// ShareBelow is the percentage of the rows below Loki, to one decimal.
func (c Counts) ShareBelow() float64 { return share(c.Below, c.Rows) }

// ShareGreen is the percentage of green rows, to one decimal.
func (c Counts) ShareGreen() float64 { return share(c.Green(), c.Rows) }

func share(n, rows int) float64 {
	if rows == 0 {
		return 0
	}
	return Round(float64(100*n)/float64(rows), 1)
}

// Distribution is the counts of each mode that has rows.
type Distribution map[string]Counts

// Add counts one row.
func (d Distribution) Add(mode string, b Band) {
	c := d[mode]
	c.Rows++
	switch b {
	case BandBelow:
		c.Below++
	case BandClose:
		c.Close++
	case BandBetween:
		c.Between++
	case BandAbove:
		c.Above++
	}
	d[mode] = c
}

// Move is one loss of the distribution ratchet.
type Move struct {
	Mode   string
	Share  bool // the share below Loki fell; otherwise the count above 2× rose
	Detail string
}

// RatchetMoves is what got worse between two distributions of the same rows, beyond both margins.
func RatchetMoves(old, new Distribution) []Move {
	var out []Move
	for _, mode := range Modes {
		a, b := old[mode], new[mode]
		if a.Rows == 0 || a.Rows != b.Rows {
			continue
		}
		n := a.Rows
		beyond := func(moved, rows int, points float64) bool {
			return moved > rows && float64(100*moved)/float64(n) > points
		}
		if beyond(a.Below-b.Below, ShareNoiseRows, ShareNoisePP) {
			out = append(out, Move{mode, true, fmt.Sprintf("share below Loki %.1f%% → %.1f%% (%d → %d of the %d rows compared on both)",
				a.ShareBelow(), b.ShareBelow(), a.Below, b.Below, n)})
		}
		if beyond(b.Above-a.Above, OverNoiseRows, OverNoisePP) {
			out = append(out, Move{mode, false, fmt.Sprintf("rows above 2× Loki %d → %d of the %d rows compared on both",
				a.Above, b.Above, n)})
		}
	}
	return out
}
