package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"

	"github.com/actions/scaleset"
	"github.com/hashicorp/go-retryablehttp"
)

var version = "dev"

// Keep the default SDK retry policy for reads, reconciliation and sessions.
// Only the dedicated client may generate single-use runner registrations.
type githubClient struct {
	*scaleset.Client
	jit *scaleset.Client
}

func (c *githubClient) GenerateJitRunnerConfig(ctx context.Context, setting *scaleset.RunnerScaleSetJitRunnerSetting, id int) (*scaleset.RunnerScaleSetJitRunnerConfig, error) {
	return c.jit.GenerateJitRunnerConfig(ctx, setting, id)
}

func newGitHubClient(t *TargetConfig) (*githubClient, error) {
	info := scaleset.SystemInfo{System: "narc", Version: version, Subsystem: "narc"}
	if t.Auth.TokenFile != "" {
		token, err := readSecretFile(t.Auth.TokenFile)
		if err != nil {
			return nil, err
		}
		return githubClients(scaleset.NewClientWithPersonalAccessToken, scaleset.NewClientWithPersonalAccessTokenConfig{
			GitHubConfigURL: t.URL, PersonalAccessToken: token, SystemInfo: info,
		})
	}
	key, err := readSecretFile(t.Auth.PrivateKeyFile)
	if err != nil {
		return nil, err
	}
	return githubClients(scaleset.NewClientWithGitHubApp, scaleset.ClientWithGitHubAppConfig{
		GitHubConfigURL: t.URL,
		GitHubAppAuth:   scaleset.GitHubAppAuth{ClientID: t.Auth.AppClientID, InstallationID: t.Auth.InstallationID, PrivateKey: key},
		SystemInfo:      info,
	})
}

func githubClients[T any](newClient func(T, ...scaleset.HTTPOption) (*scaleset.Client, error), cfg T) (*githubClient, error) {
	client, err := newClient(cfg)
	if err != nil {
		return nil, err
	}

	// GitHub may have created the runner before a 5xx or a lost response.
	// The SDK replaces CheckRetry during token refresh, so cap attempts here.
	once := retryablehttp.NewClient()
	once.RetryMax = 0
	once.HTTPClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		// Returning ErrUseLastResponse would let the outer SDK client follow a 307/308.
		return errors.New("refusing redirect on JIT client")
	}
	jit, err := newClient(cfg, scaleset.WithRetryableHTTPClint(once))
	if err != nil {
		return nil, err
	}
	return &githubClient{Client: client, jit: jit}, nil
}

// ScaleSetAPI is the subset of *scaleset.Client used for reconciliation.
type ScaleSetAPI interface {
	GetRunnerGroupByName(ctx context.Context, name string) (*scaleset.RunnerGroup, error)
	GetRunnerScaleSet(ctx context.Context, runnerGroupID int, name string) (*scaleset.RunnerScaleSet, error)
	CreateRunnerScaleSet(ctx context.Context, rs *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error)
	UpdateRunnerScaleSet(ctx context.Context, id int, rs *scaleset.RunnerScaleSet) (*scaleset.RunnerScaleSet, error)
	DeleteRunnerScaleSet(ctx context.Context, id int) error
}

type scaleChange struct {
	want, have *scaleset.RunnerScaleSet
}

func preflight(ctx context.Context, gh ScaleSetAPI, t *TargetConfig, strict bool) ([]scaleChange, error) {
	var plan []scaleChange
	for _, sc := range t.ScaleSets {
		groupID := 1 // the default runner group always has ID 1
		if sc.RunnerGroup != scaleset.DefaultRunnerGroup {
			g, err := gh.GetRunnerGroupByName(ctx, sc.RunnerGroup)
			if err != nil {
				return nil, fmt.Errorf("scale set %s: runner group %s: %w", sc.Name, sc.RunnerGroup, err)
			}
			groupID = g.ID
		}
		want := &scaleset.RunnerScaleSet{
			Name:          sc.Name,
			RunnerGroupID: groupID,
			RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true}, // narc installs the runner fresh each boot
		}
		for _, l := range sc.Labels {
			want.Labels = append(want.Labels, scaleset.Label{Name: l, Type: "System"})
		}

		have, err := gh.GetRunnerScaleSet(ctx, groupID, sc.Name)
		if err != nil {
			return nil, fmt.Errorf("scale set %s: get: %w", sc.Name, err)
		}
		if strict && have != nil && (!sameLabels(have.Labels, want.Labels) || have.RunnerSetting != want.RunnerSetting) {
			return nil, fmt.Errorf("refusing to change existing scale set %s in on-demand mode", sc.Name)
		}
		plan = append(plan, scaleChange{want, have})
	}
	return plan, nil
}

func applyScaleSets(ctx context.Context, gh ScaleSetAPI, t *TargetConfig, plan []scaleChange, owned []int, log *slog.Logger) (map[string]int, []int, error) {
	ids := map[string]int{}
	for _, change := range plan {
		want, have := change.want, change.have
		var err error
		switch {
		case have == nil:
			have, err = gh.CreateRunnerScaleSet(ctx, want)
			if err != nil {
				return nil, nil, fmt.Errorf("scale set %s: create: %w", want.Name, err)
			}
			owned = append(owned, have.ID)
			log.Info("created scale set", "target", t.URL, "scaleset", want.Name, "id", have.ID)
		case !sameLabels(have.Labels, want.Labels) || have.RunnerSetting != want.RunnerSetting:
			if _, err = gh.UpdateRunnerScaleSet(ctx, have.ID, want); err != nil {
				return nil, nil, fmt.Errorf("scale set %s: update: %w", want.Name, err)
			}
			log.Info("updated scale set", "target", t.URL, "scaleset", want.Name, "id", have.ID)
		}
		ids[want.Name] = have.ID
	}

	configured := map[int]bool{}
	for _, id := range ids {
		configured[id] = true
	}
	var keep []int
	for _, id := range owned {
		if configured[id] || !t.AllowDelete {
			if !slices.Contains(keep, id) {
				keep = append(keep, id)
			}
			continue
		}
		err := gh.DeleteRunnerScaleSet(ctx, id)
		switch {
		case err == nil, isNotFound(err):
			log.Info("deleted unconfigured scale set", "target", t.URL, "id", id)
		default:
			// Usually runners still attached; retried on the next startup.
			log.Error("delete unconfigured scale set failed", "target", t.URL, "id", id, "error", err)
			keep = append(keep, id)
		}
	}
	return ids, keep, nil
}

func sameLabels(a, b []scaleset.Label) bool {
	names := func(ls []scaleset.Label) []string {
		var out []string
		for _, l := range ls {
			out = append(out, l.Name)
		}
		slices.Sort(out)
		return out
	}
	return slices.Equal(names(a), names(b))
}
