package main

import (
	"context"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
)

// Keep the message stream open during drain for JobStarted and JobCompleted.
// An outstanding long poll can still offer work with the old capacity.
type drainSession struct {
	listener.Client
	scaler *Scaler
}

func (d drainSession) GetMessage(ctx context.Context, last, capacity int) (*scaleset.RunnerScaleSetMessage, error) {
	draining := d.scaler.draining.Load()
	if draining {
		capacity = 0
	}
	msg, err := d.Client.GetMessage(ctx, last, capacity)
	if draining && err == nil {
		d.scaler.zeroCapacity.Store(true)
	}
	return msg, err
}

func (d drainSession) AcquireJobs(ctx context.Context, ids []int64) ([]int64, error) {
	if d.scaler.draining.Load() {
		return nil, nil
	}
	return d.Client.AcquireJobs(ctx, ids)
}

// Don't infer idleness from a missing JobStarted event. The previous
// session may have received it, or a job may have been acquired just
// before the drain. Wait for a zero-capacity poll and fresh statistics.
func (s *Scaler) idleDuringDrain(ctx context.Context) bool {
	if !s.draining.Load() || !s.active.Load() || !s.zeroCapacity.Load() || len(s.runners) == 0 {
		return false
	}
	set, err := s.gh.GetRunnerScaleSetByID(ctx, s.ID)
	if err != nil {
		s.log.Warn("cannot confirm idle scale set during drain", "error", err)
		return false
	}
	if set == nil || set.Statistics == nil {
		return false
	}
	st := set.Statistics
	return st.TotalAcquiredJobs == 0 && st.TotalAssignedJobs == 0 && st.TotalRunningJobs == 0 && st.TotalBusyRunners == 0
}

// Health probes should never wait on a remote call under the scaler lock.
func drained(scalers []*Scaler) bool {
	if len(scalers) == 0 {
		return false
	}
	for _, s := range scalers {
		if !s.draining.Load() || !s.mu.TryLock() {
			return false
		}
		empty := len(s.runners) == 0 && len(s.cleanup) == 0
		s.mu.Unlock()
		if !empty {
			return false
		}
	}
	return true
}
