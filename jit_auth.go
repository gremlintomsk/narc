package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v4"
)

type JITConfig struct {
	Listen   string `toml:"listen"`
	TLSFile  string `toml:"tls_file"`
	Issuer   string `toml:"issuer"`
	Audience string `toml:"audience"`
}

const jitHost = "narc.internal"
const jitTask = "jit"

func (j JITConfig) validate() error {
	u, err := url.Parse(j.Issuer)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || j.Issuer != "https://"+u.Host || j.Audience == "" || j.TLSFile == "" || j.Listen == "" {
		return errors.New("jit requires listen, tls_file, audience and an HTTPS issuer origin")
	}
	return nil
}

// The dispatch carries only this public leaf, never the private key.
// The helper verifies the endpoint even if its discovery address changes.
func serverTrust(der []byte) (*tls.Config, error) {
	leaf, err := x509.ParseCertificate(der)
	if err != nil || leaf.IsCA {
		return nil, errors.New("expected a JIT TLS leaf")
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	if _, err = leaf.Verify(x509.VerifyOptions{DNSName: jitHost, Roots: roots}); err != nil {
		return nil, err
	}
	return &tls.Config{RootCAs: roots, ServerName: jitHost, MinVersion: tls.VersionTLS13}, nil
}

type workload struct {
	jwt.RegisteredClaims
	Namespace string `json:"nomad_namespace"`
	Job       string `json:"nomad_job_id"`
	Task      string `json:"nomad_task"`
	Alloc     string `json:"nomad_allocation_id"`
}

type verifier struct {
	config    JITConfig
	client    *http.Client
	mu        sync.Mutex
	keys      map[string]any
	refreshed time.Time
	attempted time.Time
}

var errNoKeys = errors.New("Nomad signing keys unavailable")
var errUnauthorized = errors.New("invalid workload identity")

// Only trust the configured cluster. Never follow token-supplied key URLs.
func (v *verifier) refresh(ctx context.Context) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.load(ctx)
}

func (v *verifier) load(ctx context.Context) error {
	v.attempted = time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.config.Issuer+"/.well-known/jwks.json", nil)
	if err != nil {
		return errNoKeys
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return errNoKeys
	}
	defer resp.Body.Close()
	var doc struct {
		Keys []struct{ Kid, Kty, Crv, N, E, X, Use, Alg string }
	}
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc) != nil {
		return errNoKeys
	}
	keys := map[string]any{}
	decode := base64.RawURLEncoding.DecodeString
	for _, j := range doc.Keys {
		if j.Kid == "" || (j.Use != "" && j.Use != "sig") {
			continue
		}
		if _, ok := keys[j.Kid]; ok {
			return errNoKeys
		}
		switch j.Kty {
		case "RSA":
			n, en := decode(j.N)
			e, ee := decode(j.E)
			if en == nil && ee == nil && len(n) >= 256 && len(n) <= 1024 && len(e) > 0 && len(e) <= 4 && (j.Alg == "" || j.Alg == "RS256") {
				keys[j.Kid] = &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(new(big.Int).SetBytes(e).Int64())}
			}
		case "OKP":
			x, err := decode(j.X)
			if err == nil && j.Crv == "Ed25519" && len(x) == ed25519.PublicKeySize && (j.Alg == "" || j.Alg == "EdDSA") {
				keys[j.Kid] = ed25519.PublicKey(x)
			}
		}
	}
	if len(keys) == 0 {
		return errNoKeys
	}
	v.keys = keys
	v.refreshed = time.Now()
	return nil
}

func (v *verifier) verify(ctx context.Context, raw string) (*workload, error) {
	claims := new(workload)
	tok, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		if kid == "" {
			return nil, errUnauthorized
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		stale := time.Since(v.refreshed) > 5*time.Minute
		if stale || v.keys[kid] == nil {
			if time.Since(v.attempted) > 5*time.Second {
				if err := v.load(ctx); err != nil {
					return nil, err
				}
			} else if stale {
				return nil, errNoKeys
			}
		}
		if v.keys[kid] == nil {
			return nil, errUnauthorized
		}
		return v.keys[kid], nil
	}, jwt.WithValidMethods([]string{"RS256", "EdDSA"}))
	if errors.Is(err, errNoKeys) {
		return nil, errNoKeys
	}
	if err != nil || !tok.Valid || claims.Issuer != v.config.Issuer || len(claims.Audience) != 1 || claims.Audience[0] != v.config.Audience ||
		claims.Task != jitTask || claims.Alloc == "" || claims.Job == "" || claims.ExpiresAt == nil || claims.IssuedAt == nil ||
		claims.ExpiresAt.Sub(claims.IssuedAt.Time) > 10*time.Minute {
		return nil, errUnauthorized
	}
	return claims, nil
}
