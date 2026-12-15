package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
	"github.com/hashicorp/nomad/api"
)

func testPEM(t *testing.T) string {
	t.Helper()
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{jitHost}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := x509.MarshalPKCS8PrivateKey(key)
	path := filepath.Join(t.TempDir(), "server.pem")
	bundle := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded})...)
	if err := os.WriteFile(path, bundle, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Exercise the real Nomad SDK and require conditional writes. The record
// must contain no registration, token or key material.
func testJournal(t *testing.T) *nomadAPI {
	t.Helper()
	var mu sync.Mutex
	var record api.Variable
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if !strings.HasPrefix(r.URL.Path, "/v1/var/narc/dispatch/runner/") {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		switch r.Method {
		case "PUT":
			if r.URL.Query().Get("cas") != strconv.FormatUint(record.ModifyIndex, 10) {
				w.WriteHeader(409)
				json.NewEncoder(w).Encode(record)
				return
			}
			var next api.Variable
			if err := json.NewDecoder(r.Body).Decode(&next); err != nil {
				t.Error(err)
			}
			if len(next.Items) != 2 || next.Items["binding"] == "" || next.Items["spent"] == "" {
				t.Error("unexpected receipt contents")
			}
			next.CreateIndex = 1
			next.ModifyIndex = record.ModifyIndex + 1
			record = next
		case "GET":
			if record.ModifyIndex == 0 {
				w.WriteHeader(404)
				return
			}
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
		json.NewEncoder(w).Encode(record)
	}))
	t.Cleanup(server.Close)
	client, err := api.NewClient(&api.Config{Address: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return &nomadAPI{c: client, ns: "default"}
}

type jitFixture struct {
	b    *broker
	s    *Scaler
	r    *runner
	n    *fakeNomad
	gh   *fakeGitHub
	priv ed25519.PrivateKey
}

func jitSetup(t *testing.T) *jitFixture {
	t.Helper()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	jwks := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/.well-known/jwks.json" {
			t.Error("wrong keys endpoint")
		}
		fmt.Fprintf(w, `{"keys":[{"kid":"test","kty":"OKP","crv":"Ed25519","x":"%s","alg":"EdDSA","use":"sig"}]}`, base64.RawURLEncoding.EncodeToString(pub))
	}))
	t.Cleanup(jwks.Close)
	b, err := newBroker(JITConfig{TLSFile: testPEM(t), Audience: "jit-test", Issuer: jwks.URL}, testJournal(t), new(atomic.Pointer[[]*Scaler]))
	if err != nil {
		t.Fatal(err)
	}
	b.client = jwks.Client()
	if err = b.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	f := &jitFixture{b: b, n: newFakeNomad(), gh: &fakeGitHub{}, priv: priv}
	f.restart(t)
	if len(f.n.vars) != 0 || f.gh.nextID != 0 || f.r == nil {
		t.Fatal("unexpected eager generation")
	}
	f.n.allocs[f.r.jobID] = []*api.AllocationListStub{{ID: "allocation", Namespace: "default", JobID: f.r.jobID, DesiredStatus: "run", ClientStatus: "running", TaskStates: map[string]*api.TaskState{jitTask: {State: "running"}}}}
	return f
}

func (f *jitFixture) restart(t *testing.T) {
	t.Helper()
	f.s = newTestScaler(f.gh, f.n, 1, 1)
	f.s.jit = f.b
	all := []*Scaler{f.s}
	if err := Recover(t.Context(), f.n, "runner", all, discard); err != nil {
		t.Fatal(err)
	}
	f.b.ready.Store(&all)
	f.s.HandleDesiredRunnerCount(t.Context(), 0)
	f.r = f.s.byJob("runner/dispatch-1")
}

func (f *jitFixture) token(t *testing.T, mutate func(*workload)) string {
	t.Helper()
	c := &workload{RegisteredClaims: jwt.RegisteredClaims{Issuer: f.b.config.Issuer, Audience: jwt.ClaimStrings{"jit-test"}, IssuedAt: jwt.NewNumericDate(time.Now().Add(-time.Second)), ExpiresAt: jwt.NewNumericDate(time.Now().Add(5 * time.Minute))}, Namespace: "default", Task: jitTask, Job: "runner", Alloc: "allocation"}
	if mutate != nil {
		mutate(c)
	}
	token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c)
	token.Header["kid"] = "test"
	signed, err := token.SignedString(f.priv)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func (f *jitFixture) request(token string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", "https://narc.internal/v1/jit", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("X-Runner-Name", f.r.name)
	r.Header.Set("X-Runner-Target", f.s.Target)
	w := httptest.NewRecorder()
	f.b.ServeHTTP(w, r)
	return w
}

func TestJITIdentityAndAllocation(t *testing.T) {
	f := jitSetup(t)
	for name, change := range map[string]func(*workload){
		"issuer":         func(c *workload) { c.Issuer = "other" },
		"audience":       func(c *workload) { c.Audience = []string{"nomadproject.io"} },
		"extra audience": func(c *workload) { c.Audience = append(c.Audience, "other") },
		"expired":        func(c *workload) { c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute)) },
		"unbounded":      func(c *workload) { c.ExpiresAt = nil },
		"namespace":      func(c *workload) { c.Namespace = "other" },
		"wrong task":     func(c *workload) { c.Task = "runner" },
		"wrong parent":   func(c *workload) { c.Job = "other" },
		"sibling":        func(c *workload) { c.Alloc = "sibling" },
	} {
		w := f.request(f.token(t, change))
		if w.Code != 401 && w.Code != 403 {
			t.Fatalf("%s got %d", name, w.Code)
		}
	}
	good := f.token(t, nil)
	_, f.priv, _ = ed25519.GenerateKey(rand.Reader)
	if w := f.request(f.token(t, nil)); w.Code != 401 {
		t.Fatal("foreign key accepted")
	}
	f.n.allocs[f.r.jobID][0].DesiredStatus = "stop"
	if w := f.request(good); w.Code != 403 || f.gh.nextID != 0 {
		t.Fatal("inactive allocation accepted")
	}
}

func TestJITOneUseAcrossRestart(t *testing.T) {
	f := jitSetup(t)
	token := f.token(t, nil)
	f.restart(t) // waiting helper can survive a controller restart
	health := mux(f.b.ready)
	check := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		health.ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
		if w.Code != want {
			t.Fatalf("warm readiness: got %d want %d", w.Code, want)
		}
	}
	check(503)
	var wg sync.WaitGroup
	codes := make(chan int, 8)
	for range 8 {
		wg.Go(func() { codes <- f.request(token).Code })
	}
	wg.Wait()
	close(codes)
	ok := 0
	for code := range codes {
		if code == 200 {
			ok++
		} else if code != 409 {
			t.Fatalf("HTTP %d", code)
		}
	}
	if ok != 1 || f.gh.nextID != 1 {
		t.Fatal("non-unique generation")
	}
	check(200)
	f.restart(t) // even when the previous delivery was never acknowledged
	if w := f.request(token); w.Code != 409 || f.gh.nextID != 1 {
		t.Fatalf("replayed across restart: %d", w.Code)
	}
}

func TestJITHandoff(t *testing.T) {
	f := jitSetup(t)
	srv := httptest.NewUnstartedServer(f.b)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{f.b.cert}, MinVersion: tls.VersionTLS13}
	srv.StartTLS()
	defer srv.Close()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "tmp"), 0700); err != nil {
		t.Fatal(err)
	}
	for file, data := range map[string]string{"jit.jwt": f.token(t, nil), "jit-address": srv.Listener.Addr().String()} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("NOMAD_SECRETS_DIR", dir)
	t.Setenv("NOMAD_ALLOC_DIR", dir)
	for k, v := range f.n.jobs[f.r.jobID].Meta {
		t.Setenv("NOMAD_META_"+k, v)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- handoff(ctx) }()
	path := filepath.Join(dir, "tmp", "narc.sock")
	var c net.Conn
	for c == nil {
		select {
		case err := <-done:
			t.Fatalf("helper stopped: %v", err)
		case <-ctx.Done():
			t.Fatal("socket missing")
		case <-time.After(5 * time.Millisecond):
		}
		c, _ = net.Dial("unix", path)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(4 * time.Second))
	data, err := io.ReadAll(c)
	if err != nil || string(data) != "jit-"+f.r.name+"\n" {
		t.Fatalf("incomplete handoff: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("socket still exposed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestJITInvalidConfiguration(t *testing.T) {
	const base = `
[jit]
listen = ":9443"
issuer = "https://nomad.example"
audience = "narc"
tls_file = "jit.pem"
[[target]]
url="https://github.com/o"
auth={token_file="a"}
[[target.scaleset]]
name="linux"
job="runner"
max=1`
	if _, err := loadString(t, base); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(base, "https://nomad", "http://nomad", 1),
		strings.Replace(base, ":9443", ":9090", 1),
		strings.Replace(base, "[[target]]", "[[target]]\nallow_delete=true", 1),
		strings.Replace(base, "job=\"runner\"", "job=\"../unsafe\"", 1),
		"[vault]\n" + base,
	} {
		if _, err := loadString(t, bad); err == nil {
			t.Error("accepted invalid JIT config")
		}
	}
}

func TestJITRecoveredDeadlineAndBinding(t *testing.T) {
	f := jitSetup(t)
	f.restart(t)
	f.s.MaxDuration = time.Minute
	f.s.IdleTimeout = time.Minute
	f.s.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if reason := f.s.stopReason(f.r, false); reason != "" {
		t.Fatal("shortened adopted job deadline")
	}
	f.r.jobID = "foreign/dispatch-1"
	f.n.allocs[f.r.jobID] = f.n.allocs["runner/dispatch-1"]
	f.n.allocs[f.r.jobID][0].JobID = f.r.jobID
	if w := f.request(f.token(t, nil)); w.Code != 403 || f.gh.nextID != 0 {
		t.Fatal("accepted a copied receipt")
	}
}
