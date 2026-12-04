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

package server

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	"github.com/fatedier/frp/pkg/util/vhost"
)

func TestHTTPVhostTerminatedTLS(t *testing.T) {
	t.Setenv("GODEBUG", "tlsmlkem=1")
	cfg := &v1.ServerConfig{BindAddr: "127.0.0.1"}
	cfg.BindPort, cfg.VhostHTTPPort, cfg.VhostHTTPTLSPort = testVhostPorts(t)
	require.NoError(t, cfg.Complete())
	_, err := NewService(cfg)
	require.ErrorContains(t, err, "requires vhostHTTPPort and a configured TLS certificate and key")

	backend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = fmt.Fprintf(w, "%s%s", req.Host, req.URL.RequestURI())
	}))
	backend.StartTLS()
	defer backend.Close()
	key, err := x509.MarshalPKCS8PrivateKey(backend.TLS.Certificates[0].PrivateKey)
	require.NoError(t, err)
	dir := t.TempDir()
	cfg.Transport.TLS.CertFile = filepath.Join(dir, "cert.pem")
	cfg.Transport.TLS.KeyFile = filepath.Join(dir, "key.pem")
	cfg.Transport.TLS.TrustedCaFile = cfg.Transport.TLS.CertFile
	require.NoError(t, os.WriteFile(cfg.Transport.TLS.CertFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: backend.Certificate().Raw}), 0o600))
	require.NoError(t, os.WriteFile(cfg.Transport.TLS.KeyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0o600))
	origin := httptest.NewServer(backend.Config.Handler)
	defer origin.Close()

	srv, err := NewService(cfg)
	require.NoError(t, err)
	defer srv.Close()
	require.NoError(t, srv.rc.HTTPReverseProxy.Register(vhost.RouteConfig{
		Domain: "customer.example",
		CreateConnFn: func(_ string) (net.Conn, error) {
			return net.DialTimeout("tcp", origin.Listener.Addr().String(), time.Second)
		},
	}))

	roots := x509.NewCertPool()
	roots.AddCert(backend.Certificate())
	transport := &http.Transport{
		ForceAttemptHTTP2: true,
		TLSClientConfig: &tls.Config{
			RootCAs: roots, ServerName: "example.com", CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	for _, endpoint := range []struct {
		scheme string
		port   int
	}{
		{"http", cfg.VhostHTTPPort},
		{"https", cfg.VhostHTTPTLSPort},
	} {
		req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s://127.0.0.1:%d/data?a=b", endpoint.scheme, endpoint.port), nil)
		require.NoError(t, err)
		req.Host = "customer.example"
		resp, err := client.Do(req)
		require.NoError(t, err)
		body, readErr := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, readErr)
		require.Equal(t, "customer.example/data?a=b", string(body))
		if endpoint.scheme == "https" {
			require.NotNil(t, resp.TLS)
			require.Equal(t, tls.X25519MLKEM768, resp.TLS.CurveID)
			require.NotEmpty(t, resp.TLS.VerifiedChains)
			require.Equal(t, 2, resp.ProtoMajor)
		}
	}

	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/data", cfg.VhostHTTPTLSPort))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	classicalOnly := transport.Clone()
	classicalOnly.TLSClientConfig.CurvePreferences = []tls.CurveID{tls.X25519}
	defer classicalOnly.CloseIdleConnections()
	classicalClient := &http.Client{Transport: classicalOnly, Timeout: 5 * time.Second}
	_, err = classicalClient.Get(fmt.Sprintf("https://127.0.0.1:%d/data", cfg.VhostHTTPTLSPort))
	require.ErrorContains(t, err, "handshake failure")
}

func testVhostPorts(t *testing.T) (int, int, int) {
	t.Helper()
	var ports [3]int
	for i := range ports {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		ports[i] = listener.Addr().(*net.TCPAddr).Port
	}
	return ports[0], ports[1], ports[2]
}
