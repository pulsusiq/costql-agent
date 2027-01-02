//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

func init() {
	childModes["agent"] = func() int {
		var args []string
		if err := json.Unmarshal([]byte(os.Getenv("COSTQL_AGENT_ARGS")), &args); err != nil {
			fmt.Fprintln(os.Stderr, "COSTQL_AGENT_ARGS:", err)
			return 1
		}
		e := defaultEnv()
		if address := os.Getenv("COSTQL_AGENT_GOOGLE"); address != "" {
			e.providers = map[string]provider.Factory{"gcp": gcp.At(http.DefaultClient, address, clock.Wall)}
		}
		code := realMain(args, e)
		if p := os.Getenv("COSTQL_AGENT_VMHWM"); p != "" {
			if err := testfs.WriteFile(p, []byte(vmHWM())); err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		}
		return code
	}
}

// vmHWM is this process's peak resident memory in KiB, from /proc/self/status.
func vmHWM() string {
	b, _ := os.ReadFile("/proc/self/status")
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, "VmHWM:") {
			return strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(l, "VmHWM:")), " kB")
		}
	}
	return ""
}

// childCmd is the test binary re-executed in a child mode. /proc/self/exe is
// read in the forked child, where it is this same binary.
func childCmd(ctx context.Context, mode string, extraEnv ...string) (*exec.Cmd, *bytes.Buffer) {
	cmd := exec.CommandContext(ctx, "/proc/self/exe")
	cmd.Env = append(append(os.Environ(), childEnv+"="+mode), extraEnv...)
	var out bytes.Buffer
	cmd.Stdout = &out
	return cmd, &out
}

// waitExited waits for a child that may exit non-zero; any other wait failure fails the test.
func waitExited(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	var ee *exec.ExitError
	if err := cmd.Wait(); err != nil && !errors.As(err, &ee) {
		t.Fatal(err)
	}
}

// agent starts the test binary as the agent.
func agent(t *testing.T, args []string, extraEnv ...string) (*exec.Cmd, *bytes.Buffer) {
	a, _ := json.Marshal(args)
	cmd, out := childCmd(t.Context(), "agent", append([]string{"COSTQL_AGENT_ARGS=" + string(a)}, extraEnv...)...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd, out
}

func TestSignal(t *testing.T) {
	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		t.Run(sig.String(), func(t *testing.T) {
			f := newFixture(t)
			sent := make(chan struct{}, 1)
			f.st.SetKnobs(pulsustest.Knobs{
				Delay: []pulsustest.Delay{{Match: pulsustest.Match{Method: "POST", Path: "/api/v1/cost/sources/gcp-main/imports"}, D: 5 * time.Second}},
				After: func(q pulsustest.Request) {
					if q.Method == "POST" {
						sent <- struct{}{}
					}
				},
			})
			cmd, out := agent(t, f.args(push5))
			select {
			case <-sent:
			case <-time.After(20 * time.Second):
				t.Fatal("no create", errors.Join(cmd.Process.Kill(), cmd.Wait()))
			}
			if err := cmd.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			err := cmd.Wait()
			if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 2 {
				t.Errorf("exit %v", err)
			}
			if !strings.HasPrefix(out.String(), `{"outcome":"retryable"`) {
				t.Errorf("stdout %q", out.String())
			}
			f.spoolEmpty(sig.String())
		})
	}
}
