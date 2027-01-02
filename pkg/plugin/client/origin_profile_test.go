//go:build !frps

package client

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"slices"
	"testing"
)

func TestVerifiedOriginProfiles(t *testing.T) {
	var got []bool
	observe := observeOriginTLS(func(h bool) { got = append(got, h) })
	state := &tls.ConnectionState{Version: tls.VersionTLS13}
	response := &http.Response{TLS: state}
	if err := observe(response); err != nil {
		t.Fatal(err)
	}
	state.VerifiedChains = [][]*x509.Certificate{{{}}}
	if err := observe(response); err != nil {
		t.Fatal(err)
	}
	state.HandshakeComplete = true
	for _, group := range []tls.CurveID{tls.X25519MLKEM768, tls.X25519MLKEM768, tls.X25519, tls.X25519, tls.X25519MLKEM768} {
		state.CurveID = group
		if err := observe(response); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []bool{true, false}) {
		t.Fatal(got)
	}
}
