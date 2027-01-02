//go:build !frps

package client

import (
	"crypto/tls"
	"errors"
	"slices"
	"testing"
)

func TestVerifiedOriginChanges(t *testing.T) {
	var got []bool
	denied := errors.New("denied")
	c := &tls.Config{MinVersion: tls.VersionTLS12, VerifyConnection: func(s tls.ConnectionState) error {
		if s.ServerName == "bad.example" {
			return denied
		}
		return nil
	}}
	observeOriginTLS(c, func(h bool) { got = append(got, h) })
	if c.VerifyConnection(tls.ConnectionState{ServerName: "bad.example"}) != denied {
		t.Fatal("lost trust check")
	}
	for _, group := range []tls.CurveID{tls.X25519MLKEM768, tls.X25519MLKEM768, tls.X25519, tls.X25519, tls.X25519MLKEM768} {
		if err := c.VerifyConnection(tls.ConnectionState{Version: tls.VersionTLS13, CurveID: group}); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []bool{true, false, true}) {
		t.Fatal(got)
	}
}
