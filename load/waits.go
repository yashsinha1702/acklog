package main

import (
	"math"
	"time"
)

// waits counts how long messages had to wait.
//
// There can be millions of them, so it does not keep every single time. It has a row of
// steps, each 1 % longer than the one before, and counts how many times fall into each. So
// what it says can be too much by 1 %, and never too little.
type waits struct {
	counts  [2500]int64 // the first step is for up to 1 µs, and the last ones for many hours
	number  int64
	longest time.Duration
}

const stepGrowth = 1.01

func (w *waits) add(wait time.Duration) {
	step := 0
	if micros := wait.Seconds() * 1e6; micros > 1 {
		step = int(math.Ceil(math.Log(micros) / math.Log(stepGrowth)))
	}
	w.counts[min(step, len(w.counts)-1)]++
	w.number++
	w.longest = max(w.longest, wait)
}

// within returns the time within which this share of the messages was done. For example
// 0.99 is for 99 of 100.
func (w *waits) within(share float64) time.Duration {
	left := int64(math.Ceil(share * float64(w.number)))
	for step, count := range w.counts {
		if left -= count; left <= 0 {
			end := time.Duration(math.Pow(stepGrowth, float64(step)) * float64(time.Microsecond))
			return min(end, w.longest)
		}
	}
	return w.longest
}
