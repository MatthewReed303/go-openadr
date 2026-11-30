// SPDX-License-Identifier: MIT

package server_test

import (
	"runtime"
	"strings"
)

// unsetBudget is the allocations of a request with nothing optional
// configured (TestServeHTTPAllocationBudgetUnset), as v0.9.1 had them:
// measured with go1.26.10 and go1.27.4, darwin/arm64.
func unsetBudget() (get, list float64) {
	if strings.HasPrefix(runtime.Version(), "go1.26") {
		return 23, 31
	}
	return 22, 31
}
