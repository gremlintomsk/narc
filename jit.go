package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/actions/scaleset"
	"github.com/hashicorp/nomad/api"
)

type broker struct {
	verifier
	cert      tls.Certificate
	namespace string
	key       [32]byte
	nomad     *nomadAPI
	ready     *atomic.Pointer[[]*Scaler]
}

func newBroker(cfg JITConfig, nomad *nomadAPI, ready *atomic.Pointer[[]*Scaler]) (*broker, error) {
	cert, err := tls.LoadX509KeyPair(cfg.TLSFile, cfg.TLSFile)
	if err != nil {
		return nil, fmt.Errorf("JIT TLS key pair: %w", err)
	}
	if _, err := serverTrust(cert.Certificate[0]); err != nil {
		return nil, err
	}
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		return nil, err
	}
	return &broker{cert: cert, key: sha256.Sum256(key), nomad: nomad, namespace: nomad.ns, ready: ready,
		verifier: verifier{config: cfg, client: &http.Client{Timeout: 5 * time.Second, CheckRedirect: noRedirect}}}, nil
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func (b *broker) serve(ctx context.Context, cancel context.CancelFunc) error {
	ln, err := net.Listen("tcp", b.config.Listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: b, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 40 * time.Second,
		MaxHeaderBytes: 16384, IdleTimeout: 30 * time.Second, TLSConfig: &tls.Config{Certificates: []tls.Certificate{b.cert}, MinVersion: tls.VersionTLS13}}
	context.AfterFunc(ctx, func() { srv.Close() })
	go func() {
		if err := srv.ServeTLS(ln, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel()
		}
	}()
	return nil
}

// The journal contains only a MAC over a confirmed dispatch and a spent
// flag. Possession of this public record cannot authorize a request.
func (s *Scaler) receipt(r *runner) string {
	mac := hmac.New(sha256.New, s.jit.key[:])
	json.NewEncoder(mac).Encode([]string{"narc/dispatch/v1", s.jit.namespace, s.Target, s.Name, strconv.Itoa(s.ID), s.Job, r.jobID, r.name})
	return base64.RawStdEncoding.EncodeToString(mac.Sum(nil))
}

func (s *Scaler) recordDispatch(ctx context.Context, r *runner) error {
	if s.jit == nil {
		return nil
	}
	n := s.jit.nomad
	_, _, err := n.c.Variables().CheckedCreate(&api.Variable{
		Namespace: n.ns, Path: s.recordPath(r.name), Items: map[string]string{"binding": s.receipt(r), "spent": "false"},
	}, n.w(ctx))
	if err != nil {
		return errors.New("dispatch record unavailable")
	}
	return nil
}

func (s *Scaler) recordPath(name string) string {
	if s.jit != nil {
		return "narc/dispatch/" + s.Job + "/" + name
	}
	return varPath(s.Job, name)
}

func (b *broker) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if req.Method != "POST" || req.URL.RequestURI() != "/v1/jit" || req.ContentLength != 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ss := b.ready.Load()
	if ss == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	token, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || len(token) > 12000 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), 30*time.Second)
	defer cancel()
	claims, err := b.verify(ctx, token)
	if errors.Is(err, errNoKeys) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if err != nil || claims.Namespace != b.namespace {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	name := req.Header.Get("X-Runner-Name")
	id, ok := parseRunnerName(name)
	for _, s := range *ss {
		if !ok || s.Job != claims.Job || s.ID != id || s.Target != req.Header.Get("X-Runner-Target") || s.jit != b {
			continue
		}
		jit, status := s.issue(ctx, name, claims.Alloc)
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(jit)))
		if _, err := w.Write([]byte(jit)); err == nil {
			s.jitReady.Store(true)
		}
		return
	}
	w.WriteHeader(http.StatusForbidden)
}

func (s *Scaler) issue(ctx context.Context, name, alloc string) (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.runners[name]
	if r == nil || r.jobID == "" || !s.active.Load() {
		return "", http.StatusServiceUnavailable
	}
	if !r.jobStarted.IsZero() || !r.completed.IsZero() || r.issued {
		return "", http.StatusConflict
	}

	// Verify the exact client assignment against Nomad. A parent name alone
	// would allow a sibling allocation to claim another runner's registration.
	allocs, err := s.nomad.Allocs(ctx, r.jobID)
	if err != nil || len(allocs) == 0 {
		return "", http.StatusServiceUnavailable
	}
	if len(allocs) != 1 {
		return "", http.StatusForbidden
	}
	a := allocs[0]
	if a.ID != alloc || a.Namespace != s.jit.namespace || a.JobID != r.jobID || a.DesiredStatus != "run" || a.NextAllocation != "" {
		return "", http.StatusForbidden
	}
	if a.ClientStatus != "running" || a.TaskStates[jitTask] == nil || a.TaskStates[jitTask].State != "running" {
		return "", http.StatusServiceUnavailable
	}
	n := s.jit.nomad
	record, _, err := n.c.Variables().Peek(s.recordPath(name), n.q(ctx))
	if err != nil || record == nil {
		return "", http.StatusServiceUnavailable
	}
	if !hmac.Equal([]byte(record.Items["binding"]), []byte(s.receipt(r))) {
		return "", http.StatusForbidden
	}
	if record.Items["spent"] != "false" || record.ModifyIndex == 0 || record.CreateIndex != record.ModifyIndex {
		return "", http.StatusConflict
	}
	// A registration that already exists must never be replaced, even
	// after recovery from a stale copy of the receipt.
	if !r.adoptedAt.IsZero() {
		existing, err := s.gh.GetRunnerByName(ctx, r.name)
		if err != nil {
			return "", http.StatusServiceUnavailable
		}
		if existing != nil {
			return "", http.StatusConflict
		}
	}
	// Commit before the GitHub request. An ambiguous response burns the
	// slot. The helper exits, then normal lifecycle handling replaces it.
	record.Items["spent"] = "true"
	if _, _, err = n.c.Variables().CheckedUpdate(record, n.w(ctx)); err != nil {
		return "", http.StatusServiceUnavailable
	}
	r.issued = true
	jit, err := s.gh.GenerateJitRunnerConfig(ctx, &scaleset.RunnerScaleSetJitRunnerSetting{Name: name, WorkFolder: "_work"}, s.ID)
	if err != nil || jit == nil || jit.EncodedJITConfig == "" {
		s.log.Error("JIT generation failed after reservation", "runner", name)
		return "", http.StatusBadGateway
	}
	if jit.Runner != nil {
		r.runnerID = int64(jit.Runner.ID)
	}
	return jit.EncodedJITConfig, http.StatusOK
}
