package main

import (
	"fmt"
	"image"
	"math"
	"runtime"
	"sync"
)

// parallel runs f(0..n-1) on the available cores.
func parallel(n int, f func(i int)) {
	var wg sync.WaitGroup
	workers := min(runtime.GOMAXPROCS(0), n)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += workers {
				f(i)
			}
		}(w)
	}
	wg.Wait()
}

const precisionBits = 32 - 8 - 2

func sinc(x float64) float64 {
	if x == 0 {
		return 1
	}
	x *= math.Pi
	return math.Sin(x) / x
}

func lanczos(x float64) float64 {
	if -3.0 <= x && x < 3.0 {
		return sinc(x) * sinc(x/3)
	}
	return 0
}

// kernel holds, per output index, the first input index and the fixed-point weights of the window.
type kernel struct {
	bounds []int
	k      [][]int32
}

// coefficients are the windowed-sinc weights (support 3, scaled when shrinking) of an axis, as 22-bit fixed point.
func coefficients(inSize, outSize int) kernel {
	scale := float64(inSize) / float64(outSize)
	filterScale := math.Max(scale, 1.0)
	support := 3.0 * filterScale
	ss := 1.0 / filterScale
	kn := kernel{bounds: make([]int, outSize), k: make([][]int32, outSize)}
	for xx := 0; xx < outSize; xx++ {
		center := (float64(xx) + 0.5) * scale
		xmin := int(center - support + 0.5)
		if xmin < 0 {
			xmin = 0
		}
		xmax := int(center + support + 0.5)
		if xmax > inSize {
			xmax = inSize
		}
		xmax -= xmin
		w := make([]float64, xmax)
		total := 0.0
		for x := 0; x < xmax; x++ {
			w[x] = lanczos((float64(x+xmin) - center + 0.5) * ss)
			total += w[x]
		}
		fixed := make([]int32, xmax)
		for x := range w {
			if total != 0 {
				w[x] /= total
			}
			if w[x] < 0 {
				fixed[x] = int32(-0.5 + w[x]*(1<<precisionBits))
			} else {
				fixed[x] = int32(0.5 + w[x]*(1<<precisionBits))
			}
		}
		kn.bounds[xx], kn.k[xx] = xmin, fixed
	}
	return kn
}

func clip8(v int64) uint8 {
	v >>= precisionBits
	if v < 0 {
		return 0
	}
	if v > 255 {
		return 255
	}
	return uint8(v)
}

// resizeLanczos resamples an opaque RGB image to w x h with Pillow's LANCZOS filter (horizontal pass, then vertical,
// each rounded to 8 bits).
func resizeLanczos(src *image.RGBA, w, h int) (*image.RGBA, error) {
	if w <= 0 || h <= 0 {
		return nil, fmt.Errorf("height and width must be > 0")
	}
	sw, sh := src.Bounds().Dx(), src.Bounds().Dy()
	cur := src
	if w != sw {
		kn := coefficients(sw, w)
		next := image.NewRGBA(image.Rect(0, 0, w, sh))
		parallel(sh, func(y int) {
			row := cur.Pix[y*cur.Stride:]
			o := next.Pix[y*next.Stride:]
			for x := 0; x < w; x++ {
				for c := 0; c < 3; c++ {
					acc := int64(1) << (precisionBits - 1)
					for i, kv := range kn.k[x] {
						acc += int64(row[(kn.bounds[x]+i)*4+c]) * int64(kv)
					}
					o[x*4+c] = clip8(acc)
				}
				o[x*4+3] = 255
			}
		})
		cur = next
	}
	if h != sh {
		kn := coefficients(sh, h)
		next := image.NewRGBA(image.Rect(0, 0, cur.Bounds().Dx(), h))
		cw := cur.Bounds().Dx()
		parallel(h, func(y int) {
			o := next.Pix[y*next.Stride:]
			for x := 0; x < cw; x++ {
				for c := 0; c < 3; c++ {
					acc := int64(1) << (precisionBits - 1)
					for i, kv := range kn.k[y] {
						acc += int64(cur.Pix[(kn.bounds[y]+i)*cur.Stride+x*4+c]) * int64(kv)
					}
					o[x*4+c] = clip8(acc)
				}
				o[x*4+3] = 255
			}
		})
		cur = next
	}
	if cur == src { // same size: a copy, as Pillow returns
		cp := image.NewRGBA(src.Bounds())
		copy(cp.Pix, src.Pix)
		cur = cp
	}
	return cur, nil
}
