// Copyright 2023 The frp Authors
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

package validation

import (
	"fmt"
	"slices"
	"time"

	"github.com/samber/lo"

	v1 "github.com/fatedier/frp/pkg/config/v1"
	splugin "github.com/fatedier/frp/pkg/plugin/server"
)

func (v *ConfigValidator) ValidateServerConfig(c *v1.ServerConfig) (Warning, error) {
	var (
		warnings Warning
		errs     error
	)
	if !slices.Contains(SupportedAuthMethods, c.Auth.Method) {
		errs = AppendError(errs, fmt.Errorf("invalid auth method, optional values are %v", SupportedAuthMethods))
	}
	if !lo.Every(SupportedAuthAdditionalScopes, c.Auth.AdditionalScopes) {
		errs = AppendError(errs, fmt.Errorf("invalid auth additional scopes, optional values are %v", SupportedAuthAdditionalScopes))
	}

	errs = AppendError(errs, v.validateAuthTokenSource(c.Auth.Token, c.Auth.TokenSource))

	if err := validateLogConfig(&c.Log); err != nil {
		errs = AppendError(errs, err)
	}

	if err := validateWebServerConfig(&c.WebServer); err != nil {
		errs = AppendError(errs, err)
	}

	errs = AppendError(errs, ValidatePort(c.BindPort, "bindPort"))
	errs = AppendError(errs, ValidatePort(c.KCPBindPort, "kcpBindPort"))
	errs = AppendError(errs, ValidatePort(c.QUICBindPort, "quicBindPort"))
	errs = AppendError(errs, ValidatePort(c.VhostHTTPPort, "vhostHTTPPort"))
	errs = AppendError(errs, ValidatePort(c.VhostHTTPTLSPort, "vhostHTTPTLSPort"))
	errs = AppendError(errs, ValidateVhostHTTPTLS(c))
	errs = AppendError(errs, ValidatePort(c.VhostHTTPSPort, "vhostHTTPSPort"))
	errs = AppendError(errs, ValidatePort(c.TCPMuxHTTPConnectPort, "tcpMuxHTTPConnectPort"))
	if c.Transport.MaxPoolCount < 0 {
		errs = AppendError(errs, fmt.Errorf("invalid transport.maxPoolCount, must be non-negative"))
	}

	newProxyPluginCount := 0
	newProxyResultPluginCount := 0
	for _, p := range c.HTTPPlugins {
		if !lo.Every(SupportedHTTPPluginOps, p.Ops) {
			errs = AppendError(errs, fmt.Errorf("invalid http plugin ops, optional values are %v", SupportedHTTPPluginOps))
		}
		if slices.Contains(p.Ops, splugin.OpNewProxy) {
			newProxyPluginCount++
		}
		if slices.Contains(p.Ops, splugin.OpNewProxyResult) && !slices.Contains(p.Ops, splugin.OpCloseProxy) {
			errs = AppendError(errs, fmt.Errorf("http plugin %q: %s requires %s for admission rollback", p.Name, splugin.OpNewProxyResult, splugin.OpCloseProxy))
		}
		if slices.Contains(p.Ops, splugin.OpNewProxyResult) {
			newProxyResultPluginCount++
		}
	}
	if newProxyResultPluginCount > 0 && c.Transport.HeartbeatTimeout > 0 {
		callbackCount := newProxyPluginCount + newProxyResultPluginCount
		callbackBudgetSeconds := int64(callbackCount) * int64(splugin.HTTPPluginRequestTimeout/time.Second)
		if c.Transport.HeartbeatTimeout <= callbackBudgetSeconds {
			errs = AppendError(errs, fmt.Errorf(
				"transport.heartbeatTimeout %ds must exceed aggregate synchronous NewProxy callback budget %ds "+
					"(%d NewProxy + %d NewProxyResult HTTP callbacks); raise it or disable the application heartbeat",
				c.Transport.HeartbeatTimeout,
				callbackBudgetSeconds,
				newProxyPluginCount,
				newProxyResultPluginCount,
			))
		}
	}
	return warnings, errs
}

// ValidateVhostHTTPTLS checks the prerequisites for the terminated TLS listener.
func ValidateVhostHTTPTLS(c *v1.ServerConfig) error {
	hasCert := c.VhostHTTPTLSCertFile != ""
	hasKey := c.VhostHTTPTLSKeyFile != ""
	if hasCert != hasKey || (hasCert && c.VhostHTTPTLSPort == 0) {
		return fmt.Errorf("vhostHTTPTLSCertFile and vhostHTTPTLSKeyFile must be set together with vhostHTTPTLSPort")
	}
	hasTransportCert := c.Transport.TLS.CertFile != "" && c.Transport.TLS.KeyFile != ""
	if c.VhostHTTPTLSPort > 0 && (c.VhostHTTPPort == 0 || (!hasCert && !hasTransportCert)) {
		return fmt.Errorf("vhostHTTPTLSPort requires vhostHTTPPort and a configured TLS certificate and key")
	}
	return nil
}
