package main

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// The counters for the waits must not be off by more than 1 %. The right numbers come from a
// list that has every single one.
func TestWaits(t *testing.T) {
	var w waits
	var all []time.Duration
	for range 100_000 {
		wait := time.Duration(math.Exp(rand.Float64()*20) * 1000) // from 1 µs to 8 minutes
		w.add(wait)
		all = append(all, wait)
	}
	slices.Sort(all)
	for _, share := range []float64{0.001, 0.1, 0.5, 0.9, 0.99, 0.999, 1} {
		want := all[int(math.Ceil(share*float64(len(all))))-1]
		if got := w.within(share); got < want || float64(got) > float64(want)*1.0101 {
			t.Errorf("%v of all took up to %v, want %v or up to 1 %% more", share, got, want)
		}
	}
	if w.longest != all[len(all)-1] || w.number != 100_000 {
		t.Errorf("there were %d, and the longest took %v; want 100,000 and %v", w.number, w.longest, all[len(all)-1])
	}
}
