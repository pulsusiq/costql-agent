//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/pulsustest"
)

func init() {
	childModes["agent"] = func() int {
		var args []string
		json.Unmarshal([]byte(os.Getenv("COSTQL_AGENT_ARGS")), &args)
		code := realMain(args)
		if p := os.Getenv("COSTQL_AGENT_VMHWM"); p != "" {
			os.WriteFile(p, []byte(vmHWM()), 0o600)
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

// childCmd is the test binary re-executed in a child mode.
func childCmd(mode string, extraEnv ...string) (*exec.Cmd, *bytes.Buffer) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(append(os.Environ(), childEnv+"="+mode), extraEnv...)
	var out bytes.Buffer
	cmd.Stdout = &out
	return cmd, &out
}

// agent starts the test binary as the agent.
func agent(t *testing.T, args []string, extraEnv ...string) (*exec.Cmd, *bytes.Buffer) {
	a, _ := json.Marshal(args)
	cmd, out := childCmd("agent", append([]string{"COSTQL_AGENT_ARGS=" + string(a)}, extraEnv...)...)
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
				cmd.Process.Kill()
				t.Fatal("no create")
			}
			cmd.Process.Signal(sig)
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
