//go:build go1.27

package transport

import (
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"github.com/quic-go/quic-go"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestVerifiedTunnel(t *testing.T) {
	newKey := func() *mldsa.PrivateKey {
		k, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey, key := newKey(), newKey()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, MaxPathLenZero: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, caKey.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	const host = "connect.example.test"
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{host}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, key.Public(), caKey)
	if err != nil {
		t.Fatal(err)
	}
	bundle := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root}))
	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixture.Close()
	legacyRoots := x509.NewCertPool()
	legacyRoots.AddCert(fixture.Certificate())
	legacy := &tls.Config{RootCAs: legacyRoots, ServerName: "example.com", MinVersion: tls.VersionTLS13}
	server := &tls.Config{Certificates: fixture.TLS.Certificates, MinVersion: tls.VersionTLS13}
	oldServer := server.Clone()
	pair := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	if err := EnableVerifiedTunnel(server, pair); err != nil {
		t.Fatal(err)
	}
	verified := &tls.Config{ServerName: host}
	if err := RequireVerifiedTunnel(verified, bundle); err != nil {
		t.Fatal(err)
	}
	wrongName := verified.Clone()
	wrongName.ServerName = "other.example.test"
	classical := verified.Clone()
	classical.CurvePreferences = []tls.CurveID{tls.X25519}
	wrongCA := verified.Clone()
	wrongCA.RootCAs = legacyRoots
	for _, tc := range []struct {
		name           string
		client, server *tls.Config
		want           bool
	}{
		{"legacy", legacy, server, true},
		{"verified", verified, server, true},
		{"wrong-name", wrongName, server, false},
		{"wrong-root", wrongCA, server, false},
		{"classical", classical, server, false},
		{"old-server", verified, oldServer, false},
	} {
		t.Run("tcp-"+tc.name, func(t *testing.T) {
			l, err := tls.Listen("tcp", "127.0.0.1:0", tc.server)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			go func() {
				c, err := l.Accept()
				if err == nil {
					defer c.Close()
					_ = c.(*tls.Conn).HandshakeContext(t.Context())
				}
			}()
			c, err := tls.DialWithDialer(&net.Dialer{Timeout: 3 * time.Second}, "tcp", l.Addr().String(), tc.client)
			if err == nil {
				c.Close()
			}
			if (err == nil) != tc.want {
				t.Fatalf("TCP handshake: %v", err)
			}
		})
		t.Run("quic-"+tc.name, func(t *testing.T) {
			cfg := tc.server.Clone()
			cfg.NextProtos = []string{"frp"}
			client := tc.client.Clone()
			if tc.client == legacy {
				client.NextProtos = []string{"frp"}
			}
			l, err := quic.ListenAddr("127.0.0.1:0", cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			go func() { _, _ = l.Accept(ctx) }()
			c, err := quic.DialAddr(ctx, l.Addr().String(), client, nil)
			if err == nil {
				_ = c.CloseWithError(0, "")
			}
			if (err == nil) != tc.want {
				t.Fatalf("QUIC handshake: %v", err)
			}
		})
	}
}
