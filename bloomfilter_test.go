package main

import (
	"fmt"
	"testing"
)

func TestHashPositionsAreNotAllTheSame(t *testing.T) {
	bf := NewBloomFilter(10000, 0.01)

	positions := map[uint]bool{}
	for _, p := range bf.getHashValues("apple") {
		positions[p] = true
	}

	if len(positions) < 2 {
		t.Fatalf("expected %d hash functions to hit different bits, got %d distinct position(s)", bf.k, len(positions))
	}
}

func TestFalsePositiveRateIsCloseToTarget(t *testing.T) {
	const items = 10000
	bf := NewBloomFilter(items, 0.01)
	for i := 0; i < items; i++ {
		bf.Add(fmt.Sprintf("added-%d", i))
	}

	for i := 0; i < items; i++ {
		if !bf.Contains(fmt.Sprintf("added-%d", i)) {
			t.Fatalf("false negative for added-%d", i)
		}
	}

	const probes = 100000
	falsePositives := 0
	for i := 0; i < probes; i++ {
		if bf.Contains(fmt.Sprintf("missing-%d", i)) {
			falsePositives++
		}
	}

	rate := float64(falsePositives) / probes
	t.Logf("false positive rate: %.4f", rate)
	if rate > 0.015 {
		t.Fatalf("false positive rate %.4f is well above the 0.01 target", rate)
	}
}

func TestNewBloomFilterHandlesBadInputs(t *testing.T) {
	cases := []struct {
		name  string
		items int
		rate  float64
	}{
		{"zero items", 0, 0.01},
		{"negative items", -5, 0.01},
		{"zero rate", 100, 0},
		{"rate of one", 100, 1},
		{"rate above one", 100, 1.5},
		{"negative rate", 100, -0.1},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			bf := NewBloomFilter(c.items, c.rate)
			if bf.m == 0 || bf.k == 0 {
				t.Fatalf("got m=%d k=%d, want both above zero", bf.m, bf.k)
			}
			bf.Add("apple")
			if !bf.Contains("apple") {
				t.Fatal("added item not found")
			}
		})
	}
}
