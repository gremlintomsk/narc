package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/nomad/api"
)

type unreliableNomad struct {
	*fakeNomad
	lostReply, failList, failDelete bool
	requests                        []string
}

func (n *unreliableNomad) Dispatch(ctx context.Context, job string, meta map[string]string) (string, error) {
	n.requests = append(n.requests, meta["runner_name"])
	if n.failDispatch {
		return "", context.DeadlineExceeded
	}
	id, err := n.fakeNomad.Dispatch(ctx, job, meta)
	if n.lostReply {
		n.lostReply = false
		return "", context.DeadlineExceeded
	}
	return id, err
}

func (n *unreliableNomad) Children(ctx context.Context, job string) ([]*api.JobListStub, error) {
	if n.failList {
		return nil, errors.New("offline")
	}
	return n.fakeNomad.Children(ctx, job)
}

func (n *unreliableNomad) DeleteVar(ctx context.Context, path string) error {
	if n.failDelete {
		return errors.New("offline")
	}
	return n.fakeNomad.DeleteVar(ctx, path)
}

func TestLostReplyReservesSlot(t *testing.T) {
	ctx := t.Context()
	gh := &fakeGitHub{}
	n := &unreliableNomad{fakeNomad: newFakeNomad(), lostReply: true, failList: true}
	s := newTestScaler(gh, n, 1, 1)
	s.HandleDesiredRunnerCount(ctx, 1)
	s.HandleDesiredRunnerCount(ctx, 1)
	if err := s.Reconcile(ctx); err == nil {
		t.Fatal("expected unavailable children list")
	}
	if len(n.requests) != 1 || len(n.vars) != 1 || len(gh.removed) != 0 {
		t.Fatal("lost reservation or credentials")
	}
	n.failList = false
	if err := s.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if s.byJob("runner/dispatch-1") == nil || len(n.requests) != 1 || len(n.jobs) != 1 {
		t.Fatal("existing child not recovered")
	}
}

func TestMissingDispatchReusesRegistration(t *testing.T) {
	ctx := t.Context()
	gh := &fakeGitHub{}
	n := &unreliableNomad{fakeNomad: newFakeNomad()}
	n.failDispatch = true
	s := newTestScaler(gh, n, 1, 0)
	now := time.Now()
	s.now = func() time.Time { return now }
	s.HandleDesiredRunnerCount(ctx, 1)
	n.failDispatch = false
	if err := s.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(n.requests) != 1 {
		t.Fatal("retried without waiting for Nomad")
	}
	now = now.Add(2 * time.Minute)
	if err := s.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(n.requests) != 2 || n.requests[0] != n.requests[1] || len(n.vars) != 1 || gh.nextID != 1 || s.byJob("runner/dispatch-1") == nil {
		t.Fatal("missing or duplicate registration")
	}
}

func TestDispatchIdempotencyToken(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("idempotency_token") != "linux-7-11223344" {
			t.Error("missing stable token")
		}
		w.Write([]byte(`{"DispatchedJobID":"runner/dispatch-1"}`))
	}))
	defer server.Close()
	c, err := api.NewClient(&api.Config{Address: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	n := &nomadClient{nomadAPI: &nomadAPI{c: c, ns: "default"}}
	if _, err := n.Dispatch(t.Context(), "runner", map[string]string{"runner_name": "linux-7-11223344"}); err != nil {
		t.Fatal(err)
	}
}

func TestDispatchRejection(t *testing.T) {
	for _, status := range []int{403, 503} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
		c, err := api.NewClient(&api.Config{Address: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		n := &nomadClient{nomadAPI: &nomadAPI{c: c, ns: "default"}}
		_, err = n.Dispatch(t.Context(), "runner", map[string]string{"runner_name": "linux-7-11223344"})
		server.Close()
		if err == nil || errors.Is(err, errDispatchRejected) != (status == 403) {
			t.Fatalf("status %d: %v", status, err)
		}
	}
}

func TestCleanupRetriesWithoutRestart(t *testing.T) {
	ctx := t.Context()
	gh := &fakeGitHub{}
	n := &unreliableNomad{fakeNomad: newFakeNomad(), failDelete: true}
	s := newTestScaler(gh, n, 1, 0)
	s.HandleDesiredRunnerCount(ctx, 1)
	s.HandleDesiredRunnerCount(ctx, 0)
	s.Observe(ctx, "runner/dispatch-1", "failed", nil)
	if len(n.vars) != 1 || len(s.runners) != 0 {
		t.Fatal("expected pending cleanup")
	}
	s.HandleDesiredRunnerCount(ctx, 1)
	if len(n.requests) != 1 {
		t.Fatal("slot reused before cleanup")
	}
	s.HandleDesiredRunnerCount(ctx, 0)
	n.failDelete = false
	if err := s.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(n.vars) != 0 || !slices.Equal(gh.removed, []int64{1}) {
		t.Fatal("cleanup failed or repeated deregistration")
	}
}

func TestInactiveHasNoWarmDispatch(t *testing.T) {
	ctx := t.Context()
	n := newFakeNomad()
	s := newTestScaler(&fakeGitHub{}, n, 1, 1)
	if err := s.Reconcile(ctx); err != nil || len(n.jobs) != 0 {
		t.Fatal("warm runner before listener")
	}
	s.HandleDesiredRunnerCount(ctx, 1)
	s.active.Store(false)
	s.Observe(ctx, "runner/dispatch-1", "failed", nil)
	if len(n.jobs) != 1 {
		t.Fatal("refilled after session loss")
	}
}
