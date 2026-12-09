// SPDX-License-Identifier: MIT

package client

import (
	"context"
	"errors"
	"testing"

	openadr "github.com/otfabric/go-openadr"
)

// Token gives the token the client sends: one request to the token
// endpoint for both, and the same token for a request after it.
func TestToken(t *testing.T) {
	ctx := context.Background()
	f := newFakeVTN(t)
	ven := f.ven(t, Credentials{ClientID: "ven", ClientSecret: "secret"})
	tok, err := ven.Token(ctx)
	if err != nil || tok != "token-1" {
		t.Fatalf("Token = %q, %v", tok, err)
	}
	if _, err := ven.Programs(ctx, ProgramQuery{}); err != nil {
		t.Fatalf("a request with the token Token gave: %v", err)
	}
	if again, _ := ven.Token(ctx); again != tok || f.issued.Load() != 1 {
		t.Errorf("Token again = %q after %d token requests", again, f.issued.Load())
	}
	// A token the VTN refused is not given again.
	f.issued.Add(1)
	if _, err := ven.Programs(ctx, ProgramQuery{}); err != nil {
		t.Fatal(err)
	}
	if next, _ := ven.Token(ctx); next != "token-3" {
		t.Errorf("Token after a refused token = %q, want token-3", next)
	}
	// A refused secret is the token endpoint's error.
	if _, err := f.ven(t, Credentials{ClientID: "ven", ClientSecret: "wrong"}).Token(ctx); !errors.Is(err, openadr.ErrUnauthorized) {
		t.Errorf("Token with a wrong secret: %v", err)
	}

	bl, err := NewBL(Config{BaseURL: f.URL + "/api", Tokens: StaticToken("static")})
	if err != nil {
		t.Fatal(err)
	}
	if tok, err := bl.Token(ctx); err != nil || tok != "static" {
		t.Errorf("BL Token = %q, %v", tok, err)
	}
	none, err := NewVEN(Config{BaseURL: f.URL + "/api"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := none.Token(ctx); !errors.Is(err, openadr.ErrConfiguration) {
		t.Errorf("Token without Credentials or Tokens: %v, want ErrConfiguration", err)
	}
}
