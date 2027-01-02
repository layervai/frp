// Copyright 2019 fatedier, fatedier@gmail.com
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
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httputil"
	"sync/atomic"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	"github.com/fatedier/frp/pkg/transport"
	"github.com/fatedier/frp/pkg/util/log"
)

func init() {
	Register(v1.PluginHTTP2HTTPS, NewHTTP2HTTPSPlugin)
}

type HTTP2HTTPSPlugin struct {
	opts *v1.HTTP2HTTPSPluginOptions

	*httpBridgePlugin
}

func NewHTTP2HTTPSPlugin(_ PluginContext, options v1.ClientPluginOptions) (Plugin, error) {
	opts := options.(*v1.HTTP2HTTPSPluginOptions)

	p := &HTTP2HTTPSPlugin{
		opts: opts,
	}

	tlsConfig, err := transport.NewClientTLSConfig("", "", opts.TrustedCaFile, opts.ServerName)
	if err != nil {
		return nil, fmt.Errorf("configure HTTPS origin trust: %w", err)
	}
	if opts.VerifyServerCertificate || opts.ServerName != "" {
		tlsConfig.InsecureSkipVerify = false
	}
	if !tlsConfig.InsecureSkipVerify {
		observeOriginTLS(tlsConfig, func(hybrid bool) {
			if hybrid {
				log.Infof("HTTPS origin negotiated hybrid ML-KEM")
			} else {
				log.Warnf("HTTPS origin negotiated classical key exchange")
			}
		})
	}
	tr := &http.Transport{TLSClientConfig: tlsConfig}

	rp := newHTTPBridgeReverseProxy(
		func(r *httputil.ProxyRequest) {
			r.Out.Header["X-Forwarded-For"] = r.In.Header["X-Forwarded-For"]
			r.Out.Header["X-Forwarded-Host"] = r.In.Header["X-Forwarded-Host"]
			r.Out.Header["X-Forwarded-Proto"] = r.In.Header["X-Forwarded-Proto"]
			req := r.Out
			rewriteHTTPPluginRequest(req, "https", p.opts.LocalAddr, p.opts.HostHeaderRewrite, p.opts.RequestHeaders)
		},
		tr,
	)
	p.httpBridgePlugin = newHTTPBridgePluginServer(rp, false)

	return p, nil
}

func (p *HTTP2HTTPSPlugin) Name() string {
	return v1.PluginHTTP2HTTPS
}

// Report only the first verified connection and profile changes per transport.
// Never log the SNI, address, request or certificate.
func observeOriginTLS(config *tls.Config, report func(bool)) {
	var last atomic.Uint32
	previous := config.VerifyConnection
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if previous != nil {
			if err := previous(state); err != nil {
				return err
			}
		}
		profile := uint32(1)
		if state.Version == tls.VersionTLS13 && state.CurveID == tls.X25519MLKEM768 {
			profile = 2
		}
		if last.Swap(profile) != profile {
			report(profile == 2)
		}
		return nil
	}
}
