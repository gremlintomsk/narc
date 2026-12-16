package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// VaultConfig selects KV v2 for both JIT registrations and scale set ownership.
// Use an isolated prefix for each controller, including across namespaces.
type VaultConfig struct {
	Address   string `toml:"address"`
	Mount     string `toml:"mount"`
	Prefix    string `toml:"prefix"`
	TokenFile string `toml:"token_file"`
}

var vaultName = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$`)

func vaultComponent(s string) bool { return vaultName.MatchString(s) }

func validVaultPath(s string) bool {
	for component := range strings.SplitSeq(s, "/") {
		if !vaultComponent(component) {
			return false
		}
	}
	return true
}

func (c VaultConfig) validate() error {
	u, err := url.Parse(c.Address)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.String() != "https://"+u.Host {
		return errors.New("vault.address must be an HTTPS origin without a path or credentials")
	}
	if !validVaultPath(c.Mount) || !validVaultPath(c.Prefix) || c.TokenFile == "" {
		return errors.New("vault requires a valid mount, prefix and token_file")
	}
	return nil
}

type vaultStore struct {
	cfg  VaultConfig
	http *http.Client
}

func newVaultStore(cfg VaultConfig) *vaultStore {
	return &vaultStore{cfg: cfg, http: &http.Client{
		Timeout: 15 * time.Second,
		// Never send the Vault token or a replayable request body to a redirect.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

var errVaultMissing = errors.New("Vault key not found")

// Read the current workload token on each request so Nomad can rotate it.
// Do not propagate server bodies or transport errors containing credentials.
func (v *vaultStore) request(ctx context.Context, method, endpoint, path string, body []byte, result any) error {
	if !validVaultPath(path) {
		return errors.New("invalid Vault key path")
	}
	token, err := readSecretFile(v.cfg.TokenFile)
	if err != nil || token == "" {
		return errors.New("cannot read Vault token")
	}
	address := v.cfg.Address + "/v1/" + v.cfg.Mount + "/" + endpoint + "/" + v.cfg.Prefix + "/" + path
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid Vault request")
	}
	req.Header.Set("X-Vault-Token", token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := v.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("Vault %s request failed", method)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound && (method == "LIST" || method == http.MethodGet) {
		// Vault also returns 404 for an unknown mount. Only a missing key has
		// an empty errors array. Treat routing and configuration errors as fatal.
		var missing struct {
			Errors []string `json:"errors"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&missing) == nil && missing.Errors != nil && len(missing.Errors) == 0 {
			return errVaultMissing
		}
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("Vault %s returned HTTP %d", method, resp.StatusCode)
	}
	if result == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(result); err != nil {
		return errors.New("invalid Vault response")
	}
	return nil
}

func (v *vaultStore) PutVar(ctx context.Context, path string, items map[string]string) error {
	payload := map[string]any{"data": items}
	if strings.HasPrefix(path, "nomad/jobs/") {
		// Never overwrite another runner's registration on a name collision.
		payload["options"] = map[string]int{"cas": 0}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return v.request(ctx, http.MethodPost, "data", path, b, nil)
}

func (v *vaultStore) ReadVar(ctx context.Context, path string) (map[string]string, error) {
	var resp struct {
		Data struct {
			Data map[string]string `json:"data"`
		} `json:"data"`
	}
	err := v.request(ctx, http.MethodGet, "data", path, nil, &resp)
	if errors.Is(err, errVaultMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if resp.Data.Data == nil {
		return nil, errors.New("missing Vault data")
	}
	return resp.Data.Data, nil
}

func (v *vaultStore) ListVars(ctx context.Context, prefix string) ([]string, error) {
	var resp struct {
		Data struct {
			Keys []string `json:"keys"`
		} `json:"data"`
	}
	err := v.request(ctx, "LIST", "metadata", strings.TrimSuffix(prefix, "/"), nil, &resp)
	if errors.Is(err, errVaultMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if resp.Data.Keys == nil {
		return nil, errors.New("missing Vault keys")
	}
	var paths []string
	for _, key := range resp.Data.Keys {
		if vaultComponent(key) {
			paths = append(paths, prefix+key)
		}
	}
	return paths, nil
}

func (v *vaultStore) DeleteVar(ctx context.Context, path string) error {
	// DELETE data/ only soft-deletes the current version. Purge all versions.
	return v.request(ctx, http.MethodDelete, "metadata", path, nil, nil)
}
