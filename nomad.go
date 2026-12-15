package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
)

// nomadClient implements Nomad against the real API. Address and token come
// from the environment (NOMAD_ADDR, NOMAD_TOKEN), which workload identity
// provides via the task API socket.
type nomadClient struct {
	*nomadAPI
	variableStore
}

type variableStore interface {
	PutVar(context.Context, string, map[string]string) error
	DeleteVar(context.Context, string) error
	ListVars(context.Context, string) ([]string, error)
	// Only the ownership record is read by the controller.
	ReadVar(context.Context, string) (map[string]string, error)
}

type nomadVariables struct{ *nomadAPI }

type nomadAPI struct {
	c  *api.Client
	ns string
}

func newNomadClient(namespace string, vault *VaultConfig) (*nomadClient, error) {
	cfg := api.DefaultConfig()
	cfg.Namespace = namespace
	c, err := api.NewClient(cfg)
	if err != nil {
		return nil, err
	}
	n := &nomadAPI{c: c, ns: namespace}
	var store variableStore = nomadVariables{n}
	if vault != nil {
		if err := vault.validate(); err != nil {
			return nil, err
		}
		store = newVaultStore(*vault)
	}
	return &nomadClient{n, store}, nil
}

func (n *nomadAPI) q(ctx context.Context) *api.QueryOptions {
	return (&api.QueryOptions{Namespace: n.ns}).WithContext(ctx)
}

func (n *nomadAPI) w(ctx context.Context) *api.WriteOptions {
	return (&api.WriteOptions{Namespace: n.ns}).WithContext(ctx)
}

func (n nomadVariables) PutVar(ctx context.Context, path string, items map[string]string) error {
	_, _, err := n.c.Variables().Create(&api.Variable{Namespace: n.ns, Path: path, Items: items}, n.w(ctx))
	return err
}

func (n nomadVariables) DeleteVar(ctx context.Context, path string) error {
	_, err := n.c.Variables().Delete(path, n.w(ctx))
	return err
}

func (n nomadVariables) ListVars(ctx context.Context, prefix string) ([]string, error) {
	vs, _, err := n.c.Variables().PrefixList(prefix, n.q(ctx))
	var paths []string
	for _, v := range vs {
		paths = append(paths, v.Path)
	}
	return paths, err
}

var errDispatchRejected = errors.New("dispatch rejected")

func (n *nomadClient) Dispatch(ctx context.Context, job string, meta map[string]string) (string, error) {
	opts := n.w(ctx)
	opts.IdempotencyToken = meta["runner_name"]
	resp, _, err := n.c.Jobs().Dispatch(job, meta, nil, "", opts)
	if err != nil {
		var response api.UnexpectedResponseError
		if errors.As(err, &response) {
			switch response.StatusCode() {
			case 400, 401, 403, 404, 422:
				return "", fmt.Errorf("%w: %w", errDispatchRejected, err)
			}
		}
		return "", err
	}
	if resp.DispatchedJobID == "" {
		return "", errors.New("dispatch response missing child ID")
	}
	return resp.DispatchedJobID, nil
}

func (n *nomadClient) Children(ctx context.Context, job string) ([]*api.JobListStub, error) {
	q := n.q(ctx)
	q.Prefix = job + "/dispatch-"
	jobs, _, err := n.c.Jobs().ListOptions(&api.JobListOptions{Fields: &api.JobListFields{Meta: true}}, q)
	return slices.DeleteFunc(jobs, func(j *api.JobListStub) bool { return j.ParentID != job }), err
}

func (n *nomadClient) Allocs(ctx context.Context, jobID string) ([]*api.AllocationListStub, error) {
	allocs, _, err := n.c.Jobs().Allocations(jobID, false, n.q(ctx))
	return allocs, err
}

// Stop ends a dispatched runner by scaling its groups to 0. Stopping its
// allocations instead doesn't end it: Nomad places a replacement for a
// stopped allocation whatever the reschedule policy, and the replacement
// waits forever for a JIT config narc has already deleted, holding the
// node's resources. Scaling needs only scale-job, not submit-job, and also
// ends a job that was never placed.
func (n *nomadClient) Stop(ctx context.Context, jobID string) error {
	j, _, err := n.c.Jobs().Info(jobID, n.q(ctx))
	if err != nil {
		return err
	}
	zero := 0
	for _, tg := range j.TaskGroups {
		if deref(tg.Count) == 0 {
			continue
		}
		if _, _, err := n.c.Jobs().Scale(jobID, deref(tg.Name), &zero, "narc: stop runner", false, nil, n.w(ctx)); err != nil {
			return err
		}
	}
	return nil
}

// CheckRunnerJob fetches a runner job, checks it against the runner job
// contract and returns its poststop tasks.
func (n *nomadClient) CheckRunnerJob(ctx context.Context, job string) ([]string, error) {
	return n.checkParent(ctx, job, nil)
}
func (n *nomadClient) checkParent(ctx context.Context, job string, cfg *JITConfig) ([]string, error) {
	j, _, err := n.c.Jobs().Info(job, n.q(ctx))
	if err != nil {
		return nil, fmt.Errorf("read runner job %s: %w", job, err)
	}
	if err := checkRunnerJob(j); err != nil {
		return nil, err
	}
	if cfg == nil && slices.Contains(j.ParameterizedJob.MetaRequired, "narc_tls") {
		return nil, fmt.Errorf("parent %s requires [jit] mode", job)
	}
	if cfg != nil {
		if err := checkJITParent(j, cfg); err != nil {
			return nil, fmt.Errorf("JIT parent %s: %w", job, err)
		}
	}
	return poststopTasks(j), nil
}

func poststopTasks(j *api.Job) (names []string) {
	for _, tg := range j.TaskGroups {
		for _, t := range tg.Tasks {
			if t.Lifecycle != nil && t.Lifecycle.Hook == api.TaskLifecycleHookPoststop {
				names = append(names, t.Name)
			}
		}
	}
	return names
}

func checkRunnerJob(j *api.Job) error {
	var errs []error
	if j.Type == nil || *j.Type != "batch" {
		errs = append(errs, errors.New("must be a batch job"))
	}
	if p := j.ParameterizedJob; p == nil {
		errs = append(errs, errors.New("must be parameterized"))
	} else {
		for _, k := range dispatchMeta {
			if !slices.Contains(p.MetaRequired, k) && !slices.Contains(p.MetaOptional, k) {
				errs = append(errs, fmt.Errorf("parameterized block must accept meta %q", k))
			}
		}
	}
	for _, tg := range j.TaskGroups {
		name := "group " + deref(tg.Name)
		if rp := tg.RestartPolicy; rp == nil || deref(rp.Attempts) != 0 {
			errs = append(errs, fmt.Errorf("%s: restart attempts must be 0 (a JIT config is single-use)", name))
		}
		if rp := tg.ReschedulePolicy; rp == nil || deref(rp.Attempts) != 0 || deref(rp.Unlimited) {
			errs = append(errs, fmt.Errorf("%s: reschedule must be attempts = 0, unlimited = false", name))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("runner job %s breaks the runner job contract: %w", deref(j.ID), errors.Join(errs...))
	}
	return nil
}

func deref[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}

// Watch follows the allocation event stream and hands each allocation update
// to the scale set that owns it. It reconnects until ctx is cancelled.
func (n *nomadClient) Watch(ctx context.Context, scalers []*Scaler, log *slog.Logger) {
	for ctx.Err() == nil {
		err := n.watch(ctx, scalers)
		if ctx.Err() != nil {
			return
		}
		log.Warn("event stream ended, reconnecting", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

func (n *nomadClient) watch(ctx context.Context, scalers []*Scaler) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := n.c.EventStream().Stream(ctx, map[api.Topic][]string{api.TopicAllocation: {"*"}}, 0, n.q(ctx))
	if err != nil {
		return err
	}
	for evs := range ch {
		if evs.Err != nil {
			return evs.Err
		}
		for _, e := range evs.Events {
			a, err := e.Allocation()
			if err != nil || a == nil {
				continue
			}
			for _, s := range scalers {
				if s.Observe(ctx, a.JobID, a.ClientStatus, a.TaskStates) {
					break
				}
			}
		}
	}
	return errors.New("stream closed")
}

func (n nomadVariables) ReadVar(ctx context.Context, path string) (map[string]string, error) {
	v, _, err := n.c.Variables().Read(path, n.q(ctx))
	if errors.Is(err, api.ErrVariablePathNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return v.Items, nil
}

// The scale set API has no way to list or tag owned sets.
func (n *nomadClient) ReadOwned(ctx context.Context, path string) (map[string][]int, error) {
	owned := map[string][]int{}
	items, err := n.ReadVar(ctx, path)
	if err != nil {
		return nil, err
	}
	if items == nil {
		return owned, nil
	}
	if err := json.Unmarshal([]byte(items["owned"]), &owned); err != nil || owned == nil {
		return nil, errors.New("invalid scale set ownership record")
	}
	return owned, nil
}

func (n *nomadClient) WriteOwned(ctx context.Context, path string, owned map[string][]int) error {
	b, err := json.Marshal(owned)
	if err != nil {
		return err
	}
	return n.PutVar(ctx, path, map[string]string{"owned": string(b)})
}

func isNotFound(err error) bool {
	return err != nil && strings.Contains(err.Error(), "404")
}

func checkJITParent(job *api.Job, cfg *JITConfig) error {
	if !slices.Contains(job.ParameterizedJob.MetaRequired, "narc_tls") || len(job.TaskGroups) != 1 || deref(job.TaskGroups[0].Count) != 1 {
		return errors.New("require narc_tls and exactly one allocation")
	}
	for _, task := range job.TaskGroups[0].Tasks {
		if task.Name != jitTask || task.Lifecycle == nil || task.Lifecycle.Hook != "prestart" || !task.Lifecycle.Sidecar {
			continue
		}
		for _, id := range task.Identities {
			if id.Name == "narc" && slices.Equal(id.Audience, []string{cfg.Audience}) && id.File && !id.Env && id.Filepath == "secrets/jit.jwt" && id.TTL > 0 && id.TTL <= 10*time.Minute {
				return nil
			}
		}
	}
	return errors.New("missing prestart sidecar with a dedicated JIT identity")
}
