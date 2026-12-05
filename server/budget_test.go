// SPDX-License-Identifier: MIT

package server_test

import (
	"runtime"
	"strings"
)

// unsetBudget is the allocations of a request with nothing optional
// configured (TestServeHTTPAllocationBudgetUnset): those of v0.9.1, and
// since v0.14.0 the 9 of the call of the Validator on a goroutine of its
// own within Config.DecisionTimeout (decide.Call), which every request
// with a token makes; measured with go1.26.11 and go1.27.4, darwin/arm64.
func unsetBudget() (get, list float64) {
	if strings.HasPrefix(runtime.Version(), "go1.26") {
		return 32, 40
	}
	return 31, 40
}
