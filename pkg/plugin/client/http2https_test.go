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

//go:build !frps

package client

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	v1 "github.com/fatedier/frp/pkg/config/v1"
)

func TestHTTP2HTTPSOriginVerification(t *testing.T) {
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "customer.example" || r.URL.RequestURI() != "/test?a=b" || r.TLS == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Test-SNI", r.TLS.ServerName)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer origin.Close()

	ca := filepath.Join(t.TempDir(), "origin-ca.pem")
	pemCert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: origin.Certificate().Raw})
	if err := os.WriteFile(ca, pemCert, 0o600); err != nil {
		t.Fatal(err)
	}
	addr := origin.Listener.Addr().String()
	for _, tc := range []struct {
		name, addr, ca, tlsName string
		verify                  bool
		wantStatus              int
	}{
		{"trusted origin", addr, ca, "", true, http.StatusNoContent},
		{"unknown origin", addr, "", "", true, http.StatusBadGateway},
		{"wrong name", strings.Replace(addr, "127.0.0.1", "localhost", 1), ca, "", true, http.StatusBadGateway},
		{"private CA implies verification", strings.Replace(addr, "127.0.0.1", "localhost", 1), ca, "", false, http.StatusBadGateway},
		{"explicit SNI on an IP dial", addr, ca, "example.com", true, http.StatusNoContent},
		{"explicit name implies verification with system CAs", addr, "", "example.com", false, http.StatusBadGateway},
		{"legacy", addr, "", "", false, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plugin, err := NewHTTP2HTTPSPlugin(PluginContext{}, &v1.HTTP2HTTPSPluginOptions{
				LocalAddr: tc.addr, VerifyServerCertificate: tc.verify, TrustedCaFile: tc.ca, ServerName: tc.tlsName,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer plugin.Close()
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "http://customer.example/test?a=b", nil)
			plugin.(*HTTP2HTTPSPlugin).s.Handler.ServeHTTP(response, request)
			if response.Code != tc.wantStatus {
				t.Fatalf("response status = %d, want %d", response.Code, tc.wantStatus)
			}
			if response.Code == http.StatusNoContent && response.Header().Get("Test-SNI") != tc.tlsName {
				t.Fatalf("origin SNI = %q, want %q", response.Header().Get("Test-SNI"), tc.tlsName)
			}
		})
	}
	if _, err := NewHTTP2HTTPSPlugin(PluginContext{}, &v1.HTTP2HTTPSPluginOptions{
		LocalAddr: addr, TrustedCaFile: filepath.Join(t.TempDir(), "absent.pem"),
	}); err == nil {
		t.Fatal("the plugin accepted a missing CA file")
	}
}
