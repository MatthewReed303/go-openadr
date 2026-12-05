// SPDX-License-Identifier: MIT

// Package appframe tells whether the calling goroutine runs application code
// that the module called, by the frame the module calls it through, not by
// an identifier of the goroutine: the module calls the application's code
// through Call (package guard, and so the lanes of package lane, and the
// decision hooks of package decide), and Inside reports whether Call's frame
// is on the calling goroutine's stack. It is the only place of the module
// that reads a stack (TestNoGoroutineIdentity in the module root). Run is
// Call for a call kept in a value (Runner).
//
// The Close and Shutdown methods of the module use it: called from a
// callback, they must not wait for the goroutine they run on. Inside cannot
// say which callback, nor of which component: a component asks it only
// while one of its own goroutines is in a call, and then treats the caller
// as that call (it does not wait for it, and counts it as abandoned while
// it runs).
//
// Inside may say false for a goroutine Call did call (a false negative, for
// example code that a callback runs on a goroutine of its own and waits
// for): Close then waits for that goroutine as for any other, within its
// bound, and counts what it leaves running. It never says true for a
// goroutine that is not in code Call called.
package appframe

import (
	"reflect"
	"runtime"
)

// Call calls f, the application's code. Its frame is what Inside looks
// for, so it is never inlined (TestCallNotInlined).
//
//go:noinline
func Call(f func()) {
	f()
}

// Runner is the application's code that Run calls: a call the module
// keeps in a value of its own, so that calling it allocates nothing more.
type Runner interface{ RunApp() }

// Run calls r.RunApp(), the application's code. Its frame is what Inside
// looks for, as Call's (TestCallNotInlined).
//
//go:noinline
func Run(r Runner) {
	r.RunApp()
}

// callEntry and runEntry are the entry addresses of Call and Run.
var (
	callEntry = reflect.ValueOf(Call).Pointer()
	runEntry  = reflect.ValueOf(Run).Pointer()
)

// Inside reports whether the calling goroutine runs, at any depth, a
// function that Call or Run called. It walks the whole stack, however deep: it is
// meant for Close and Shutdown, not for a hot path.
func Inside() bool {
	pcs := make([]uintptr, 64)
	for {
		n := runtime.Callers(1, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, 2*len(pcs))
	}
	frames := runtime.CallersFrames(pcs)
	for {
		f, more := frames.Next()
		if f.Entry == callEntry || f.Entry == runEntry {
			return true
		}
		if !more {
			return false
		}
	}
}
