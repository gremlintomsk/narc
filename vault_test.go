package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestVaultConfig(t *testing.T) {
	const base = `
[vault]
address = "https://vault.example:8200"
mount = "kv"
prefix = "test/pool"
token_file = "/secrets/vault_token"
[[target]]
url = "https://github.com/o"
auth = { token_file = "x" }
[[target.scaleset]]
name = "a"
job = "j"
max = 1`
	c, err := loadString(t, base)
	if err != nil || c.Vault == nil {
		t.Fatalf("valid Vault config: %v", err)
	}
	for old, bad := range map[string]string{
		"https://vault.example": "http://vault.example",
		"test/pool":             "../pool",
		"/secrets/vault_token":  "",
		`job = "j"`:             `job = "j/extra"`,
		`name = "a"`:            `name = "a?b"`,
	} {
		if _, err := loadString(t, strings.Replace(base, old, bad, 1)); err == nil {
			t.Errorf("accepted unsafe config change %q", old)
		}
	}
}

// Use the real HTTP client and trust just the test server's TLS certificate.
func vaultFixture(t *testing.T, handler http.HandlerFunc) (*nomadClient, func(string)) {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	file := filepath.Join(t.TempDir(), "token")
	rotate := func(token string) {
		if err := os.WriteFile(file, []byte(token+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rotate("first")
	nosend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected Nomad request: %s", r.URL.Path)
		w.WriteHeader(500)
	}))
	t.Cleanup(nosend.Close)
	t.Setenv("NOMAD_ADDR", nosend.URL)
	n, err := newNomadClient("test", &VaultConfig{Address: srv.URL, Mount: "kv", Prefix: "ci", TokenFile: file})
	if err != nil {
		t.Fatal(err)
	}
	n.variableStore.(*vaultStore).http.Transport = srv.Client().Transport
	return n, rotate
}

func TestVaultStorage(t *testing.T) {
	const prefix = "nomad/jobs/runner/"
	const name = "linux-7-aabbccdd"
	ctx := t.Context()
	n, rotate := vaultFixture(t, func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("X-Vault-Token")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/kv/data/ci/state":
			if token != "first" {
				t.Error("wrong initial token")
			}
			fmt.Fprint(w, `{"data":{"data":{"owned":"{\"example\":[7]}"}}}`)
		case "POST /v1/kv/data/ci/state":
			var payload struct{ Data map[string]string }
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Data["owned"] != `{"example":[7]}` {
				t.Error("wrong ownership data")
			}
			fmt.Fprint(w, `{"data":{"version":1}}`)
		case "POST /v1/kv/data/ci/nomad/jobs/runner/" + name:
			if token != "rotated" {
				t.Error("stale Vault token")
			}
			var payload struct {
				Data    map[string]string
				Options struct{ CAS *int }
			}
			if json.NewDecoder(r.Body).Decode(&payload) != nil || payload.Data["jitconfig"] != "fake" || payload.Options.CAS == nil || *payload.Options.CAS != 0 {
				t.Error("expected create-only JIT write")
			}
			fmt.Fprint(w, `{"data":{"version":1}}`)
		case "LIST /v1/kv/metadata/ci/nomad/jobs/runner":
			fmt.Fprint(w, `{"data":{"keys":["linux-7-aabbccdd","folder/","../unsafe"]}}`)
		case "DELETE /v1/kv/metadata/ci/nomad/jobs/runner/" + name:
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
		}
	})
	owned, err := n.ReadOwned(ctx, "state")
	if err != nil || !slices.Equal(owned["example"], []int{7}) {
		t.Fatalf("ownership read: %v %v", owned, err)
	}
	if err := n.WriteOwned(ctx, "state", owned); err != nil {
		t.Fatal(err)
	}
	rotate("rotated")
	if err := n.PutVar(ctx, prefix+name, map[string]string{"jitconfig": "fake"}); err != nil {
		t.Fatal(err)
	}
	paths, err := n.ListVars(ctx, prefix)
	if err != nil || !slices.Equal(paths, []string{prefix + name}) {
		t.Fatalf("list: %v %v", paths, err)
	}
	if err := n.DeleteVar(ctx, prefix+name); err != nil {
		t.Fatal(err)
	}
}

func TestVaultMissingAndErrors(t *testing.T) {
	n, _ := vaultFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/kv/data/ci/state", "/v1/kv/metadata/ci/empty":
			http.Error(w, `{"errors":[]}`, 404)
		case "/v1/kv/data/ci/redirect":
			http.Redirect(w, r, "/unexpected", 307)
		case "/v1/kv/data/ci/denied":
			http.Error(w, "sensitive-response", 403)
		case "/v1/kv/data/ci/wrong":
			http.Error(w, `{"errors":["unknown mount"]}`, 404)
		case "/v1/kv/data/ci/invalid":
			io.WriteString(w, `{}`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	})
	ctx := t.Context()
	if owned, err := n.ReadOwned(ctx, "state"); err != nil || owned == nil || len(owned) != 0 {
		t.Fatalf("new ownership record: %v %v", owned, err)
	}
	if paths, err := n.ListVars(ctx, "empty/"); err != nil || len(paths) != 0 {
		t.Fatalf("empty list: %v %v", paths, err)
	}
	for _, path := range []string{"redirect", "denied", "wrong", "invalid", "../state"} {
		if _, err := n.ReadOwned(ctx, path); err == nil || strings.Contains(err.Error(), "sensitive-response") {
			t.Errorf("invalid error for %s", path)
		}
	}
}

// Use the actual Nomad HTTP boundary so a fallback write or dispatch fails the test.
func TestVaultWriteFailurePreventsDispatch(t *testing.T) {
	n, _ := vaultFixture(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "permission denied", 403)
	})

	gh := &fakeGitHub{}
	s := newTestScaler(gh, n, 1, 1)
	if count, err := s.HandleDesiredRunnerCount(t.Context(), 0); err != nil || count != 0 || !slices.Equal(gh.removed, []int64{1}) {
		t.Fatalf("failed JIT write: count=%d removed=%v err=%v", count, gh.removed, err)
	}
}
