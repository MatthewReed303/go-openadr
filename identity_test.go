// SPDX-License-Identifier: MIT

package openadr

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// TestNoGoroutineIdentity: whether code runs inside a callback of the
// module is told by the frame through which the module calls it
// (internal/appframe), never by a goroutine ID read from a stack dump. No
// library code calls runtime.Stack or keeps goroutine IDs; only the leak
// check of the tests does.
func TestNoGoroutineIdentity(t *testing.T) {
	stack := regexp.MustCompile(`runtime\.Stack\(|goid\.|"github.com/otfabric/go-openadr/internal/goid"`)
	var hits []string
	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == "internal/goid" {
				hits = append(hits, path+": package of goroutine IDs")
			}
			if path != "." && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasPrefix(path, "internal/leakcheck/") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			code, _, _ := strings.Cut(line, "//")
			if stack.MatchString(code) {
				hits = append(hits, path+":"+strconv.Itoa(i+1)+": "+strings.TrimSpace(line))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) > 0 {
		t.Errorf("goroutine identity in library code:\n%s", strings.Join(hits, "\n"))
	}
}
