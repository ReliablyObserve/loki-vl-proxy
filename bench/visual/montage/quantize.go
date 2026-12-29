package main

import (
	"cmp"
	"image"
	"image/color"
	"slices"
)

type colorCount struct {
	rgb uint32 // r<<16 | g<<8 | b
	n   int
}

// palettes is a median cut of an image's colour histogram. The cut is a sequence of splits, each of the box that
// weighs most (pixels x widest channel range) at its median pixel, so the boxes of a smaller palette are the first
// boxes of a larger one: the 32, 64 and 128 colour palettes of one image come from one pass.
type palettes struct {
	cs    []colorCount // all colours; a box is a range of it, reordered inside its range by its own splits
	boxes []box
	snap  map[int][]box
	index []uint8
}

// box is a range [lo, hi) of the colours with its pixel count and its widest channel (ch, span), kept so a box is
// measured once.
type box struct{ lo, hi, total, ch, span int }

func channel(c uint32, ch int) uint32 { return (c >> (16 - 8*uint(ch))) & 0xff }

func newPalettes(img *image.RGBA) *palettes {
	keys := make([]uint32, 0, len(img.Pix)/4)
	for i := 0; i+3 < len(img.Pix); i += 4 {
		keys = append(keys, uint32(img.Pix[i])<<16|uint32(img.Pix[i+1])<<8|uint32(img.Pix[i+2]))
	}
	slices.Sort(keys)
	var cs []colorCount
	for _, k := range keys {
		if n := len(cs); n > 0 && cs[n-1].rgb == k {
			cs[n-1].n++
		} else {
			cs = append(cs, colorCount{k, 1})
		}
	}
	p := &palettes{cs: cs, snap: map[int][]box{}}
	p.boxes = []box{p.measure(0, len(cs))}
	return p
}

func (p *palettes) measure(lo, hi int) box {
	b := box{lo: lo, hi: hi, span: -1}
	l, h := [3]uint32{255, 255, 255}, [3]uint32{}
	for _, c := range p.cs[lo:hi] {
		b.total += c.n
		for i := 0; i < 3; i++ {
			v := channel(c.rgb, i)
			l[i], h[i] = min(l[i], v), max(h[i], v)
		}
	}
	for i := 0; i < 3; i++ {
		if s := int(h[i] - l[i]); s > b.span {
			b.ch, b.span = i, s
		}
	}
	return b
}

// split cuts boxes until there are n of them, or none can be cut.
func (p *palettes) split(n int) {
	for len(p.boxes) < n {
		bi, best := -1, 0
		for i, b := range p.boxes {
			if b.hi-b.lo >= 2 && b.span > 0 && b.total*b.span > best {
				bi, best = i, b.total*b.span
			}
		}
		if bi < 0 {
			return
		}
		b := p.boxes[bi]
		part := p.cs[b.lo:b.hi]
		slices.SortFunc(part, func(x, y colorCount) int {
			if c := cmp.Compare(channel(x.rgb, b.ch), channel(y.rgb, b.ch)); c != 0 {
				return c
			}
			return cmp.Compare(x.rgb, y.rgb)
		})
		half, acc, cut := b.total/2, 0, 1
		for i, c := range part {
			acc += c.n
			if acc >= half {
				cut = i + 1
				break
			}
		}
		if cut >= len(part) {
			cut = len(part) - 1
		}
		p.boxes[bi] = p.measure(b.lo, b.lo+cut)
		p.boxes = append(p.boxes, p.measure(b.lo+cut, b.hi))
		if k := len(p.boxes); k == 32 || k == 64 || k == 128 {
			p.snap[k] = slices.Clone(p.boxes)
		}
	}
}

// image maps img to the palette of at most n colours (each box's pixel-weighted mean; a pixel takes its box's entry).
func (p *palettes) image(img *image.RGBA, n int) *image.Paletted {
	p.split(n)
	boxes, ok := p.snap[n]
	if !ok { // fewer colours than n: the cut is complete
		boxes = slices.Clone(p.boxes)
	}
	// A larger palette sorted inside the ranges of a smaller one's boxes: sets are unchanged, so a snapshot stays valid.
	pal := make(color.Palette, len(boxes))
	index := p.lookup()
	for i, b := range boxes {
		var s [3]int
		t := 0
		for _, c := range p.cs[b.lo:b.hi] {
			t += c.n
			for k := 0; k < 3; k++ {
				s[k] += int(channel(c.rgb, k)) * c.n
			}
			index[c.rgb] = uint8(i)
		}
		if t == 0 {
			t = 1
		}
		pal[i] = color.RGBA{uint8((s[0] + t/2) / t), uint8((s[1] + t/2) / t), uint8((s[2] + t/2) / t), 255}
	}
	out := image.NewPaletted(img.Bounds(), pal)
	w := img.Bounds().Dx()
	for y := 0; y < img.Bounds().Dy(); y++ {
		for x := 0; x < w; x++ {
			o := img.PixOffset(x, y)
			out.Pix[y*out.Stride+x] = index[uint32(img.Pix[o])<<16|uint32(img.Pix[o+1])<<8|uint32(img.Pix[o+2])]
		}
	}
	return out
}

// lookup is the colour to palette index table, one per palette, 16 MiB for all 24-bit colours.
func (p *palettes) lookup() []uint8 {
	if p.index == nil {
		p.index = make([]uint8, 1<<24)
	}
	return p.index
}
