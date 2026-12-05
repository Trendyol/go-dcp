package servicediscovery

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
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

type fileStamp struct {
	modTime time.Time
	size    int64
}

func statFileStamp(path string) (fileStamp, error) {
	info, err := os.Stat(path)
	if err != nil {
		return fileStamp{}, err
	}
	return fileStamp{modTime: info.ModTime(), size: info.Size()}, nil
}

type reloadingKeyPair struct {
	certPath  string
	keyPath   string
	mu        sync.RWMutex
	cert      *tls.Certificate
	certStamp fileStamp
	keyStamp  fileStamp
}

func newReloadingKeyPair(certPath, keyPath, role string) (*reloadingKeyPair, error) {
	cleanCert := filepath.Clean(certPath)
	cleanKey := filepath.Clean(keyPath)
	cert, err := tls.LoadX509KeyPair(cleanCert, cleanKey)
	if err != nil {
		return nil, fmt.Errorf("load rpc %s tls key pair: %w", role, err)
	}
	cs, _ := statFileStamp(cleanCert)
	ks, _ := statFileStamp(cleanKey)
	return &reloadingKeyPair{
		certPath:  cleanCert,
		keyPath:   cleanKey,
		cert:      &cert,
		certStamp: cs,
		keyStamp:  ks,
	}, nil
}

func (r *reloadingKeyPair) current() *tls.Certificate {
	cs, csErr := statFileStamp(r.certPath)
	ks, ksErr := statFileStamp(r.keyPath)

	r.mu.RLock()
	cached := r.cert
	unchanged := csErr == nil && ksErr == nil && cs == r.certStamp && ks == r.keyStamp
	r.mu.RUnlock()
	if unchanged || csErr != nil || ksErr != nil {
		return cached
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if cs == r.certStamp && ks == r.keyStamp {
		return r.cert
	}
	cert, err := tls.LoadX509KeyPair(r.certPath, r.keyPath)
	if err != nil {
		logger.Log.Warn("failed to reload rotated rpc tls key pair, keeping cached certificate", "error", err)
		return r.cert
	}
	r.cert = &cert
	r.certStamp = cs
	r.keyStamp = ks
	return r.cert
}

func (r *reloadingKeyPair) getCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return r.current(), nil
}

func (r *reloadingKeyPair) getClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	return r.current(), nil
}

type reloadingCertPool struct {
	caPath string
	mu     sync.RWMutex
	pool   *x509.CertPool
	stamp  fileStamp
}

func newReloadingCertPool(caPath string) (*reloadingCertPool, error) {
	cleanCA := filepath.Clean(caPath)
	pool, err := loadCertPoolFromFile(cleanCA)
	if err != nil {
		return nil, err
	}
	st, _ := statFileStamp(cleanCA)
	return &reloadingCertPool{
		caPath: cleanCA,
		pool:   pool,
		stamp:  st,
	}, nil
}

func (r *reloadingCertPool) current() *x509.CertPool {
	st, err := statFileStamp(r.caPath)
	r.mu.RLock()
	cached := r.pool
	unchanged := err == nil && st == r.stamp
	r.mu.RUnlock()
	if unchanged || err != nil {
		return cached
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if st == r.stamp {
		return r.pool
	}
	pool, loadErr := loadCertPoolFromFile(r.caPath)
	if loadErr != nil {
		logger.Log.Warn("failed to reload rotated rpc tls ca pool, keeping cached pool", "error", loadErr)
		return r.pool
	}
	r.pool = pool
	r.stamp = st
	return r.pool
}

// BuildServerTLSConfig constructs a server *tls.Config from config.RPCTLS.
// Certificates and CA bundles are reloaded dynamically when files change on disk.
// Returns (nil, nil) when TLS is disabled.
func BuildServerTLSConfig(cfg config.RPCTLS) (*tls.Config, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	if cfg.CertPath == "" || cfg.KeyPath == "" {
		return nil, errors.New("rpc server tls requires certPath and keyPath")
	}

	kp, err := newReloadingKeyPair(cfg.CertPath, cfg.KeyPath, "server")
	if err != nil {
		return nil, err
	}

	tlsCfg := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		GetCertificate: kp.getCertificate,
	}

	if cfg.ClientAuth {
		if cfg.CAPath != "" {
			caPool, poolErr := newReloadingCertPool(cfg.CAPath)
			if poolErr != nil {
				return nil, poolErr
			}
			tlsCfg.ClientCAs = caPool.current()
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
			tlsCfg.NextProtos = []string{"h2"}
			baseCfg := tlsCfg.Clone()
			tlsCfg.GetConfigForClient = func(_ *tls.ClientHelloInfo) (*tls.Config, error) {
				cloned := baseCfg.Clone()
				cloned.ClientCAs = caPool.current()
				return cloned, nil
			}
		} else {
			clientCAs, sysErr := x509.SystemCertPool()
			if sysErr != nil {
				return nil, fmt.Errorf("load system cert pool for rpc tls clientAuth: %w", sysErr)
			}
			tlsCfg.ClientCAs = clientCAs
			tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
	}

	return tlsCfg, nil
}

// BuildClientTLSConfig constructs a client *tls.Config from config.RPCTLS.
// Client certificates are reloaded dynamically when files change on disk.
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
		kp, err := newReloadingKeyPair(cfg.CertPath, cfg.KeyPath, "client")
		if err != nil {
			return nil, err
		}
		tlsCfg.GetClientCertificate = kp.getClientCertificate
	}

	return tlsCfg, nil
}
