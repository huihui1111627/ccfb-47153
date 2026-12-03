package sim

import "math"

// PCG32 is a deterministic 64-bit-state PCG random number generator so that
// simulation runs with the same seed are bit-for-bit reproducible.
type PCG32 struct {
	state uint64
	inc   uint64
}

func NewPCG32(seed uint64) *PCG32 {
	r := &PCG32{}
	r.inc = (seed<<1)&^uint64(1) | 1
	// one initial step
	r.state = 0
	r.Uint32()
	r.state += seed*6364136223846793005 + 1442695040888963407
	r.Uint32()
	return r
}

// Uint32 returns a uniformly distributed 32-bit value.
func (r *PCG32) Uint32() uint32 {
	old := r.state
	r.state = old*6364136223846793005 + r.inc
	xorshifted := uint32(((old >> 18) ^ old) >> 27)
	rot := uint32(old >> 59)
	return (xorshifted >> rot) | (xorshifted << ((-rot) & 31))
}

// Float64 returns a value in [0, 1).
func (r *PCG32) Float64() float64 {
	return float64(r.Uint32()>>8) / float64(1<<24)
}

// Intn returns an integer in [0, n). n must be > 0.
func (r *PCG32) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Uint32() % uint32(n))
}

// Exp returns an exponentially distributed duration with the given mean.
func (r *PCG32) Exp(mean Time) Time {
	u := r.Float64()
	if u < 1e-12 {
		u = 1e-12
	}
	// -ln(1-u)
	l := -math.Log1p(-u)
	return Time(float64(mean) * l)
}

// Booln returns true with probability p.
func (r *PCG32) Booln(p float64) bool {
	return r.Float64() < p
}

// Pick returns one of the weights chosen proportionally.
func (r *PCG32) Pick(weights []int) int {
	total := 0
	for _, w := range weights {
		total += w
	}
	if total <= 0 {
		return 0
	}
	v := r.Intn(total)
	for i, w := range weights {
		v -= w
		if v < 0 {
			return i
		}
	}
	return len(weights) - 1
}
