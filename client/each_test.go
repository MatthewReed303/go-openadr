// SPDX-License-Identifier: MIT

package client_test

import (
	"context"
	"errors"
	"testing"

	openadr "github.com/otfabric/go-openadr"
	"github.com/otfabric/go-openadr/client"
)

// Each pages through a search until a short page, stops when the loop
// does, and reports a search that returns the same full page again.
func TestEach(t *testing.T) {
	pages := func(n int, repeat bool) func(context.Context, client.Page) ([]int, error) {
		return func(_ context.Context, p client.Page) ([]int, error) {
			if repeat {
				p.Skip = 0
			}
			var items []int
			for i := p.Skip; i < min(n, p.Skip+p.Limit); i++ {
				items = append(items, i)
			}
			return items, nil
		}
	}
	got := 0
	for item, err := range client.Each(context.Background(), pages(120, false)) {
		if err != nil || item != got {
			t.Fatalf("item %d: %d, %v", got, item, err)
		}
		got++
	}
	if got != 120 {
		t.Errorf("%d items, want 120", got)
	}
	for _, err := range client.Each(context.Background(), pages(120, false)) {
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	var last error
	for _, err := range client.Each(context.Background(), pages(120, true)) {
		last = err
	}
	if !errors.Is(last, openadr.ErrProtocol) {
		t.Errorf("a VTN that does not honour skip: %v", last)
	}
	failed := errors.New("failed")
	for _, err := range client.Each(context.Background(), func(context.Context, client.Page) ([]int, error) { return nil, failed }) {
		if !errors.Is(err, failed) {
			t.Errorf("a search that fails: %v", err)
		}
	}
}
