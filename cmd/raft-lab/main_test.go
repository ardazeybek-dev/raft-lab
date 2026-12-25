package main

import (
	"math"
	"testing"
)

func TestCheckFlags(t *testing.T) {
	if got := checkFlags(5, 5000, 1, 0.1, nil); got != "" {
		t.Errorf("defaults rejected: %s", got)
	}
	bad := map[string]string{
		"nodes": checkFlags(10, 1, 1, 0, nil),
		"ticks": checkFlags(5, 0, 1, 0, nil),
		"seeds": checkFlags(5, 1, 0, 0, nil),
		"drop":  checkFlags(5, 1, 1, 1.5, nil),
		"NaN":   checkFlags(5, 1, 1, math.NaN(), nil),
		"args":  checkFlags(5, 1, 1, 0, []string{"chaos"}),
	}
	for name, problem := range bad {
		if problem == "" {
			t.Errorf("bad %s accepted", name)
		}
	}
}
