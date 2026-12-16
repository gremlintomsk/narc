package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
)

type testSession struct {
	listener.Client
	capacity, acquisitions int
}

func (f *testSession) GetMessage(_ context.Context, _, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	f.capacity = capacity
	return nil, nil
}
func (f *testSession) AcquireJobs(_ context.Context, ids []int64) ([]int64, error) {
	f.acquisitions++
	return ids, nil
}

func TestDrainSession(t *testing.T) {
	ctx := t.Context()
	s := newTestScaler(&fakeGitHub{}, newFakeNomad(), 1, 1)
	client := &testSession{}
	d := drainSession{Client: client, scaler: s}
	d.GetMessage(ctx, 0, 1)
	d.AcquireJobs(ctx, []int64{12})
	if client.capacity != 1 || client.acquisitions != 1 {
		t.Fatal("normal listener blocked")
	}
	s.draining.Store(true)
	ids, err := d.AcquireJobs(ctx, []int64{13}) // response to the previous long poll
	if err != nil || len(ids) != 0 || client.acquisitions != 1 || s.zeroCapacity.Load() {
		t.Fatal("accepted late job")
	}
	d.GetMessage(ctx, 0, 1)
	if client.capacity != 0 || !s.zeroCapacity.Load() {
		t.Fatal("capacity still advertised")
	}
}

func TestDrainWaitsForRunnersAndCleanup(t *testing.T) {
	ctx := t.Context()
	gh := &fakeGitHub{}
	n := &unreliableNomad{fakeNomad: newFakeNomad()}
	s := newTestScaler(gh, n, 2, 2)
	other := newTestScaler(gh, n, 1, 1)
	other.draining = s.draining
	all := []*Scaler{s, other}
	var ready atomic.Pointer[[]*Scaler]
	ready.Store(&all)
	handler := mux(&ready)
	status := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Fatalf("%s got %d want %d", path, w.Code, want)
		}
	}
	status("/drained", 503)
	s.HandleDesiredRunnerCount(ctx, 1)
	busy := s.byJob("runner/dispatch-1")
	idle := s.byJob("runner/dispatch-2")
	s.HandleJobStarted(ctx, &scaleset.JobStarted{RunnerName: busy.name, RunnerID: 1})
	s.draining.Store(true)
	other.HandleDesiredRunnerCount(ctx, 1)
	s.HandleDesiredRunnerCount(ctx, 2)
	status("/healthz", 200)
	status("/drained", 503)
	checkHeld := func() {
		t.Helper()
		if err := s.Reconcile(ctx); err != nil || len(n.stopped) != 0 || len(n.jobs) != 2 {
			t.Fatalf("premature stop/refill %v %v", n.stopped, err)
		}
	}
	checkHeld()
	s.zeroCapacity.Store(true)
	checkHeld() // unavailable statistics
	gh.stats = &scaleset.RunnerScaleSetStatistic{TotalRunningJobs: 1}
	checkHeld()
	gh.stats = &scaleset.RunnerScaleSetStatistic{}
	if err := s.Reconcile(ctx); err != nil || !slices.Equal(n.stopped, []string{idle.jobID}) {
		t.Fatalf("expected only idle stop: %v %v", n.stopped, err)
	}
	s.Observe(ctx, idle.jobID, "complete", nil)
	status("/drained", 503)
	n.failDelete = true
	s.HandleJobCompleted(ctx, &scaleset.JobCompleted{RunnerName: busy.name})
	s.Observe(ctx, busy.jobID, "complete", nil)
	status("/drained", 503)
	n.failDelete = false
	if err := s.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	status("/drained", 200)
	if len(n.jobs) != 2 || len(n.vars) != 0 || len(s.runners) != 0 {
		t.Fatal("drain replaced runner or left credentials")
	}
}
