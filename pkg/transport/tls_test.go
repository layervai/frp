// Copyright 2026 The frp Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func TestGeneratedTLSCertificateUsesP256(t *testing.T) {
	config, err := NewServerTLSConfig("", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(config.Certificates) != 1 {
		t.Fatal("expected one generated certificate")
	}
	cert, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	key, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || key.Curve != elliptic.P256() || cert.SignatureAlgorithm != x509.ECDSAWithSHA256 {
		t.Fatal("expected a P-256 certificate with an ECDSA SHA-256 signature")
	}
	if err := cert.CheckSignature(cert.SignatureAlgorithm, cert.RawTBSCertificate, cert.Signature); err != nil {
		t.Fatal(err)
	}
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		t.Run(tls.VersionName(version), func(t *testing.T) {
			serverConfig := config.Clone()
			serverConfig.MinVersion, serverConfig.MaxVersion = version, version
			clientConfig, err := NewClientTLSConfig("", "", "", "")
			if err != nil {
				t.Fatal(err)
			}
			clientConfig.MinVersion, clientConfig.MaxVersion = version, version
			serverPipe, clientPipe := net.Pipe()
			t.Cleanup(func() {
				_ = serverPipe.Close()
				_ = clientPipe.Close()
			})
			for _, conn := range []net.Conn{serverPipe, clientPipe} {
				if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan error, 1)
			go func() { done <- tls.Server(serverPipe, serverConfig).Handshake() }()
			client := tls.Client(clientPipe, clientConfig)
			if err := client.Handshake(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if client.ConnectionState().Version != version {
				t.Fatal("wrong negotiated TLS version")
			}
		})
	}
}

func TestGeneratedPrivateKeyWorksForSSH(t *testing.T) {
	key, err := NewRandomPrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.ParsePrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if signer.PublicKey().Type() != ssh.KeyAlgoECDSA256 {
		t.Fatal("expected an ECDSA P-256 SSH signer")
	}
	message := []byte("FRP generated host key")
	signature, err := signer.Sign(rand.Reader, message)
	if err != nil {
		t.Fatal(err)
	}
	if err := signer.PublicKey().Verify(message, signature); err != nil {
		t.Fatal(err)
	}
}
