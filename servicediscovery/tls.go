package servicediscovery

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Trendyol/go-dcp/config"
)

func loadCertPoolFromFile(caPath string) (*x509.CertPool, error) {
	pemBytes, err := os.ReadFile(filepath.Clean(caPath))
	if err != nil {
		return nil, fmt.Errorf("read rpc tls ca file %q: %w", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("parse rpc tls ca certificates from %q: invalid PEM", caPath)
	}
	return pool, nil
}

// BuildServerTLSConfig constructs a server *tls.Config from config.RPCTLS.
// Returns (nil, nil) when TLS is disabled.
func BuildServerTLSConfig(cfg config.RPCTLS) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	if cfg.CertPath == "" || cfg.KeyPath == "" {
		return nil, errors.New("rpc server tls requires certPath and keyPath")
	}

	cert, err := tls.LoadX509KeyPair(filepath.Clean(cfg.CertPath), filepath.Clean(cfg.KeyPath))
	if err != nil {
		return nil, fmt.Errorf("load rpc server tls key pair: %w", err)
	}

	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}

	if cfg.ClientAuth {
		var clientCAs *x509.CertPool
		if cfg.CAPath != "" {
			clientCAs, err = loadCertPoolFromFile(cfg.CAPath)
			if err != nil {
				return nil, err
			}
		} else {
			clientCAs, err = x509.SystemCertPool()
			if err != nil {
				return nil, fmt.Errorf("load system cert pool for rpc tls clientAuth: %w", err)
			}
		}
		tlsCfg.ClientCAs = clientCAs
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
	}

	return tlsCfg, nil
}

// BuildClientTLSConfig constructs a client *tls.Config from config.RPCTLS.
// Returns (nil, nil) when TLS is disabled.
func BuildClientTLSConfig(cfg config.RPCTLS) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ServerName:         cfg.ServerName,
		InsecureSkipVerify: cfg.InsecureSkipVerify, //nolint:gosec // operator-configured rpc tls option
	}

	if cfg.CAPath != "" {
		rootCAs, err := loadCertPoolFromFile(cfg.CAPath)
		if err != nil {
			return nil, err
		}
		tlsCfg.RootCAs = rootCAs
	}

	if cfg.CertPath != "" || cfg.KeyPath != "" {
		if cfg.CertPath == "" || cfg.KeyPath == "" {
			return nil, errors.New("rpc client tls requires both certPath and keyPath for client certificate")
		}
		cert, err := tls.LoadX509KeyPair(filepath.Clean(cfg.CertPath), filepath.Clean(cfg.KeyPath))
		if err != nil {
			return nil, fmt.Errorf("load rpc client tls key pair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}
