package pdfeval

import (
	"math"
	"sort"
	"time"
)

// Seconds summarises durations.
type Seconds struct {
	N    int     `json:"n"`
	Mean float64 `json:"mean"`
	P95  float64 `json:"p95"`
}

// Summarize computes the mean and the 95th percentile (nearest rank) of durations.
func Summarize(ds []time.Duration) Seconds {
	if len(ds) == 0 {
		return Seconds{}
	}
	s := make([]float64, len(ds))
	var sum float64
	for i, d := range ds {
		s[i] = d.Seconds()
		sum += s[i]
	}
	sort.Float64s(s)
	rank := int(math.Ceil(0.95*float64(len(s)))) - 1
	return Seconds{N: len(s), Mean: sum / float64(len(s)), P95: s[max(rank, 0)]}
}

// Rate is a share of agreeing cases out of N.
type Rate struct {
	N     int     `json:"n"`
	Agree int     `json:"agree"`
	Share float64 `json:"share"`
}

func newRate(agree, n int) Rate {
	r := Rate{N: n, Agree: agree}
	if n > 0 {
		r.Share = float64(agree) / float64(n)
	}
	return r
}
