package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/actions/scaleset"
)

// Count requests at the HTTP boundary. A single SDK call can send several POSTs.
func TestGitHubDoesNotReplayJIT(t *testing.T) {
	for _, failure := range []string{"502", "lost response", "307"} {
		t.Run(failure, func(t *testing.T) {
			var posts, reads atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("POST /api/v3/orgs/example/actions/runners/registration-token", func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusCreated)
				fmt.Fprint(w, `{"token":"test"}`)
			})
			mux.HandleFunc("POST /api/v3/actions/runner-registration", func(w http.ResponseWriter, r *http.Request) {
				// The SDK reads the expiry from this synthetic admin token.
				fmt.Fprintf(w, `{"url":"http://%s","token":"eyJhbGciOiJIUzI1NiJ9.eyJleHAiOjQxMDI0NDQ4MDB9.YWJj"}`, r.Host)
			})
			mux.HandleFunc("POST /_apis/runtime/runnerscalesets/7/generatejitconfig", func(w http.ResponseWriter, r *http.Request) {
				if posts.Add(1) > 1 {
					w.WriteHeader(http.StatusConflict)
					return
				}
				switch failure {
				case "502":
					w.WriteHeader(http.StatusBadGateway)
				case "lost response":
					panic(http.ErrAbortHandler)
				case "307":
					http.Redirect(w, r, r.URL.Path, http.StatusTemporaryRedirect)
				}
			})
			mux.HandleFunc("GET /_apis/runtime/runnerscalesets/7", func(w http.ResponseWriter, r *http.Request) {
				if reads.Add(1) == 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				fmt.Fprint(w, `{"id":7}`)
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			token := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
				t.Fatal(err)
			}
			client, err := newGitHubClient(&TargetConfig{URL: server.URL + "/example", Auth: AuthConfig{TokenFile: token}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.GenerateJitRunnerConfig(t.Context(), &scaleset.RunnerScaleSetJitRunnerSetting{Name: "runner"}, 7)
			if err == nil || posts.Load() != 1 {
				t.Fatalf("got %d JIT POSTs, err=%v; want one failed POST", posts.Load(), err)
			}
			if failure == "502" {
				set, err := client.GetRunnerScaleSetByID(t.Context(), 7)
				if err != nil || set == nil || set.ID != 7 || reads.Load() != 2 {
					t.Fatalf("scale set read after transient error: set=%v, err=%v, reads=%d", set, err, reads.Load())
				}
			}
		})
	}
}
