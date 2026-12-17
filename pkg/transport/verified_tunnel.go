package transport

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"slices"
	"strings"
)

// An explicit ALPN distinguishes clients that have the private root. Merely
// advertising ML-DSA support does not mean the client trusts our issuer.
const verifiedTunnelProtocol = "frp-mldsa65-v1"

// EnableVerifiedTunnel preserves the original TCP and QUIC handshakes for
// existing clients. Only a client requesting this protocol gets the private leaf.
func EnableVerifiedTunnel(base *tls.Config, pair tls.Certificate) error {
	if len(pair.Certificate) == 0 {
		return errors.New("missing verified tunnel certificate")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return err
	}
	if leaf.PublicKeyAlgorithm.String() != "ML-DSA" || leaf.SignatureAlgorithm.String() != "ML-DSA-65" || leaf.IsCA {
		return errors.New("expected ML-DSA-65 tunnel certificate")
	}
	pair.Leaf = leaf
	// ML-DSA-65 is available as a named constant only from Go 1.27.
	pair.SupportedSignatureAlgorithms = []tls.SignatureScheme{0x0905}
	verified := base.Clone()
	verified.Certificates = []tls.Certificate{pair}
	verified.NextProtos = []string{verifiedTunnelProtocol}
	verified.MinVersion = tls.VersionTLS13
	verified.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	verified.SessionTicketsDisabled = true
	base.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		if slices.Contains(hello.SupportedProtos, verifiedTunnelProtocol) {
			return verified, nil
		}
		return nil, nil
	}
	return nil
}

// RequireVerifiedTunnel never retries with public trust or the legacy protocol.
func RequireVerifiedTunnel(config *tls.Config, root string) error {
	if config.ServerName == "" {
		return errors.New("verified tunnel requires a server name")
	}
	root = strings.TrimSpace(root)
	const begin = "-----BEGIN CERTIFICATE-----"
	block, rest := pem.Decode([]byte(root))
	if !strings.HasPrefix(root, begin) ||
		strings.Count(root, begin) != 1 ||
		block == nil ||
		block.Type != "CERTIFICATE" ||
		len(block.Headers) != 0 ||
		len(rest) != 0 {
		return errors.New("expected one verified tunnel root")
	}
	ca, err := x509.ParseCertificate(block.Bytes)
	if err != nil || !ca.IsCA || !ca.MaxPathLenZero || ca.SignatureAlgorithm.String() != "ML-DSA-65" || ca.CheckSignatureFrom(ca) != nil {
		return errors.New("invalid ML-DSA-65 tunnel root")
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	config.InsecureSkipVerify = false
	config.RootCAs = pool
	config.MinVersion = tls.VersionTLS13
	config.NextProtos = []string{verifiedTunnelProtocol}
	config.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
	previous := config.VerifyConnection
	config.VerifyConnection = func(s tls.ConnectionState) error {
		if s.NegotiatedProtocol != verifiedTunnelProtocol ||
			s.CurveID != tls.X25519MLKEM768 ||
			len(s.VerifiedChains) == 0 ||
			len(s.VerifiedChains[0]) != 2 ||
			s.VerifiedChains[0][0].PublicKeyAlgorithm.String() != "ML-DSA" ||
			s.VerifiedChains[0][0].SignatureAlgorithm.String() != "ML-DSA-65" {
			return errors.New("unexpected verified tunnel handshake")
		}
		if previous != nil {
			return previous(s)
		}
		return nil
	}
	return nil
}
