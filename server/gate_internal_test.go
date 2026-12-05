// SPDX-License-Identifier: MIT

package server

import "testing"

// A gate refuses the calls of an owner while one of its calls that was
// given up on has not returned, and, with a most, the calls of every owner
// without one when most of them have not returned.
func TestGateByOwner(t *testing.T) {
	g := &gate{most: 2}
	if !g.admit("a") || !g.admit("b") {
		t.Fatal("refused before anything was given up on")
	}
	g.abandoned("a")
	if g.admit("a") || !g.admit("b") {
		t.Error("with a's call given up on, want a refused and b admitted")
	}
	g.abandoned("b")
	if g.admit("c") {
		t.Error("with two calls given up on of a gate of two, c was admitted")
	}
	g.returned("a")
	if !g.admit("a") || !g.admit("c") || g.admit("b") {
		t.Error("once a's call returned, want a and c admitted and b refused")
	}
	// A call that returns before it is accounted as given up on.
	g.returned("b")
	g.returned("c")
	g.abandoned("c")
	if !g.admit("b") || !g.admit("c") || len(g.stuck) != 0 || g.total != 0 {
		t.Errorf("stuck %v, total %d, want none", g.stuck, g.total)
	}

	// A fresh gate told of the return first.
	fresh := &gate{most: 1}
	fresh.returned("d")
	fresh.abandoned("d")
	if !fresh.admit("d") || fresh.total != 0 {
		t.Errorf("stuck %v, total %d, want none", fresh.stuck, fresh.total)
	}

	// Without a most, one owner for all.
	all := &gate{}
	all.abandoned("x")
	if all.admit("y") {
		t.Error("a gate without a most admitted another owner while a call was given up on")
	}
	all.returned("x")
	if !all.admit("y") {
		t.Error("refused once the call returned")
	}
}
