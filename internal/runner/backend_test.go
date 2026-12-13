package runner

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/liviumuraru/dag/internal/model"
)

func TestNewBackend(t *testing.T) {
	t.Setenv("DAG_AGY_BIN", "/custom/agy")
	t.Setenv("DAG_CLAUDE_BIN", "/custom/claude")
	t.Setenv("DAG_CODEX_BIN", "/custom/codex")

	b, err := NewBackend("agy", "")
	if err != nil {
		t.Fatalf("NewBackend(agy): %v", err)
	}
	if b.Name() != "agy" {
		t.Fatalf("expected name agy, got %q", b.Name())
	}
	if b.(*agyBackend).bin != "/custom/agy" {
		t.Fatalf("expected DAG_AGY_BIN override, got %q", b.(*agyBackend).bin)
	}

	b, err = NewBackend("claude", "")
	if err != nil {
		t.Fatalf("NewBackend(claude): %v", err)
	}
	if b.Name() != "claude" || b.(*claudeBackend).bin != "/custom/claude" {
		t.Fatalf("unexpected claude backend: %+v", b)
	}

	b, err = NewBackend("codex", "")
	if err != nil {
		t.Fatalf("NewBackend(codex): %v", err)
	}
	if b.Name() != "codex" || b.(*codexBackend).bin != "/custom/codex" {
		t.Fatalf("unexpected codex backend: %+v", b)
	}

	for _, alias := range []string{"exec", "cmd"} {
		b, err = NewBackend(alias, "cat")
		if err != nil {
			t.Fatalf("NewBackend(%s): %v", alias, err)
		}
		if b.Name() != "exec" {
			t.Fatalf("expected exec name for %s, got %q", alias, b.Name())
		}
		if _, err := NewBackend(alias, "  "); err == nil {
			t.Fatalf("expected error when cmdTemplate is empty for %s", alias)
		}
	}

	if _, err := NewBackend("unknown-runtime", ""); err == nil {
		t.Fatalf("expected error for unknown runtime")
	}
}

func TestAgyBuildArgs(t *testing.T) {
	b := &agyBackend{bin: "agy"}

	tests := []struct {
		name string
		req  RunRequest
		want []string
	}{
		{
			name: "executor default",
			req: RunRequest{
				Model:     "gemini-2.5-pro",
				Role:      model.LeaseRoleExecutor,
				Prompt:    "fix bug",
				ExtraArgs: []string{"--timeout", "60"},
			},
			want: []string{
				"--print", "--output-format", "stream-json",
				"--model", "gemini-2.5-pro",
				"--mode", "auto",
				"--timeout", "60",
				"fix bug",
			},
		},
		{
			name: "executor sandbox",
			req: RunRequest{
				Model:   "gemini-2.5-pro",
				Role:    model.LeaseRoleExecutor,
				Sandbox: true,
				Prompt:  "run safely",
			},
			want: []string{
				"--print", "--output-format", "stream-json",
				"--model", "gemini-2.5-pro",
				"--sandbox",
				"run safely",
			},
		},
		{
			name: "verifier readonly with json schema",
			req: RunRequest{
				Model:      "gemini-2.5-pro",
				Role:       model.LeaseRoleVerifier,
				ReadOnly:   true,
				Sandbox:    true, // ReadOnly takes precedence over Sandbox
				JSONSchema: `{"type":"object"}`,
				Prompt:     "review diff",
			},
			want: []string{
				"--print", "--output-format", "stream-json",
				"--model", "gemini-2.5-pro",
				"--mode", "plan",
				"--json-schema", `{"type":"object"}`,
				"review diff",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := b.buildArgs(tc.req)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("args mismatch:\n got: %#v\nwant: %#v", got, tc.want)
			}
		})
	}
}

func TestClaudeBuildArgs(t *testing.T) {
	b := &claudeBackend{bin: "claude"}

	tests := []struct {
		name string
		req  RunRequest
		want []string
	}{
		{
			name: "executor default",
			req: RunRequest{
				Model:     "claude-sonnet-4-5",
				Role:      model.LeaseRoleExecutor,
				Prompt:    "implement feature",
				ExtraArgs: []string{"--max-turns", "10"},
			},
			want: []string{
				"-p", "--output-format", "stream-json", "--verbose",
				"--model", "claude-sonnet-4-5",
				"--permission-mode", "bypassPermissions",
				"--max-turns", "10",
				"implement feature",
			},
		},
		{
			name: "executor sandbox omits bypassPermissions",
			req: RunRequest{
				Model:   "claude-sonnet-4-5",
				Role:    model.LeaseRoleExecutor,
				Sandbox: true,
				Prompt:  "sandboxed task",
			},
			want: []string{
				"-p", "--output-format", "stream-json", "--verbose",
				"--model", "claude-sonnet-4-5",
				"sandboxed task",
			},
		},
		{
			name: "verifier plan mode",
			req: RunRequest{
				Model:    "claude-opus-4-5",
				Role:     model.LeaseRoleVerifier,
				ReadOnly: true,
				Prompt:   "audit changes",
			},
			want: []string{
				"-p", "--output-format", "stream-json", "--verbose",
				"--model", "claude-opus-4-5",
				"--permission-mode", "plan",
				"audit changes",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := b.buildArgs(tc.req)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("args mismatch:\n got: %#v\nwant: %#v", got, tc.want)
			}
		})
	}
}

func TestCodexBuildArgs(t *testing.T) {
	b := &codexBackend{bin: "codex"}

	tests := []struct {
		name string
		req  RunRequest
		want []string
	}{
		{
			name: "executor default",
			req: RunRequest{
				Model:     "o4-mini",
				Role:      model.LeaseRoleExecutor,
				Prompt:    "write code",
				ExtraArgs: []string{"--skip-git-repo-check"},
			},
			want: []string{
				"exec", "--json",
				"--model", "o4-mini",
				"--full-auto",
				"--skip-git-repo-check",
				"-",
			},
		},
		{
			name: "executor sandbox",
			req: RunRequest{
				Model:   "o4-mini",
				Role:    model.LeaseRoleExecutor,
				Sandbox: true,
				Prompt:  "write code",
			},
			want: []string{
				"exec", "--json",
				"--model", "o4-mini",
				"--sandbox", "workspace-write",
				"-",
			},
		},
		{
			name: "verifier read-only",
			req: RunRequest{
				Model:    "o3",
				Role:     model.LeaseRoleVerifier,
				ReadOnly: true,
				Prompt:   "verify code",
			},
			want: []string{
				"exec", "--json",
				"--model", "o3",
				"--sandbox", "read-only",
				"-",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := b.buildArgs(tc.req)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("args mismatch:\n got: %#v\nwant: %#v", got, tc.want)
			}
		})
	}
}

func TestAgyParserFixtures(t *testing.T) {
	t.Run("ndjson stream with deltas and result", func(t *testing.T) {
		lines := []string{
			`{"type":"delta","delta":"Working on it... "}` + "\n",
			`{"type":"tool_use","name":"edit_file"}` + "\n",
			`{"type":"text","text":"Done."}` + "\n",
			`{"type":"result","result":"All tests pass.","usage":{"input_tokens":1200,"output_tokens":340},"total_cost_usd":0.0155}` + "\n",
		}
		p := &agyParser{}
		var chunks []string
		for _, l := range lines {
			if c := p.ParseLine(l); c != "" {
				chunks = append(chunks, c)
			}
		}
		var res RunResult
		p.Finalize(&res)

		if res.FinalText != "All tests pass." {
			t.Fatalf("FinalText = %q, want %q", res.FinalText, "All tests pass.")
		}
		if res.InputTokens != 1200 || res.OutputTokens != 340 {
			t.Fatalf("tokens = (%d, %d), want (1200, 340)", res.InputTokens, res.OutputTokens)
		}
		if res.CostUSD != 0.0155 {
			t.Fatalf("CostUSD = %v, want 0.0155", res.CostUSD)
		}
		if len(chunks) != 3 {
			t.Fatalf("expected 3 streamed chunks, got %d: %#v", len(chunks), chunks)
		}
	})

	t.Run("single json object fallback", func(t *testing.T) {
		p := &agyParser{}
		p.ParseLine(`{"result":"Single JSON answer","input_tokens":50,"output_tokens":20,"cost_usd":0.002}` + "\n")
		var res RunResult
		p.Finalize(&res)
		if res.FinalText != "Single JSON answer" || res.InputTokens != 50 || res.OutputTokens != 20 || res.CostUSD != 0.002 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("plain text fallback", func(t *testing.T) {
		p := &agyParser{}
		p.ParseLine("hello world\n")
		p.ParseLine("second line\n")
		var res RunResult
		p.Finalize(&res)
		if res.FinalText != "hello world\nsecond line" {
			t.Fatalf("FinalText = %q, want plain text", res.FinalText)
		}
	})
}

func TestClaudeParserFixture(t *testing.T) {
	lines := []string{
		`{"type":"system","subtype":"init","session_id":"sess-1"}` + "\n",
		`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Checking files..."},{"type":"tool_use","name":"Read"}],"usage":{"input_tokens":500,"output_tokens":100}}}` + "\n",
		`{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"Everything looks good."}]}}` + "\n",
		`{"type":"result","subtype":"success","is_error":false,"result":"Final verification passed.","total_cost_usd":0.0421,"usage":{"input_tokens":2100,"output_tokens":480}}` + "\n",
	}

	p := &claudeParser{}
	var chunks []string
	for _, l := range lines {
		if c := p.ParseLine(l); c != "" {
			chunks = append(chunks, c)
		}
	}
	var res RunResult
	p.Finalize(&res)

	if res.FinalText != "Final verification passed." {
		t.Fatalf("FinalText = %q, want %q", res.FinalText, "Final verification passed.")
	}
	if res.InputTokens != 2100 || res.OutputTokens != 480 {
		t.Fatalf("tokens = (%d, %d), want (2100, 480)", res.InputTokens, res.OutputTokens)
	}
	if res.CostUSD != 0.0421 {
		t.Fatalf("CostUSD = %v, want 0.0421", res.CostUSD)
	}
	if len(chunks) != 2 {
		t.Fatalf("expected 2 assistant text chunks, got %d: %#v", len(chunks), chunks)
	}
}

func TestCodexParserFixture(t *testing.T) {
	lines := []string{
		`{"type":"thread.started","thread_id":"thr_123"}` + "\n",
		`{"type":"turn.started"}` + "\n",
		`{"type":"item.completed","item":{"id":"item_1","type":"command_execution","command":"go test ./..."}}` + "\n",
		`{"type":"item.completed","item":{"id":"item_2","type":"agent_message","text":"Implemented backend adapters."}}` + "\n",
		`{"type":"turn.completed","usage":{"input_tokens":800,"cached_input_tokens":100,"output_tokens":210}}` + "\n",
		`{"type":"turn.completed","usage":{"input_tokens":200,"output_tokens":40,"cost_usd":0.008}}` + "\n",
	}

	p := &codexParser{}
	var chunks []string
	for _, l := range lines {
		if c := p.ParseLine(l); c != "" {
			chunks = append(chunks, c)
		}
	}
	var res RunResult
	p.Finalize(&res)

	if res.FinalText != "Implemented backend adapters." {
		t.Fatalf("FinalText = %q, want %q", res.FinalText, "Implemented backend adapters.")
	}
	if res.InputTokens != 1000 || res.OutputTokens != 250 {
		t.Fatalf("tokens = (%d, %d), want (1000, 250)", res.InputTokens, res.OutputTokens)
	}
	if res.CostUSD != 0.008 {
		t.Fatalf("CostUSD = %v, want 0.008", res.CostUSD)
	}
	if len(chunks) != 2 {
		t.Fatalf("expected 2 chunks, got %d: %#v", len(chunks), chunks)
	}
}

func TestExecBackendExecutionAndStreaming(t *testing.T) {
	workDir := t.TempDir()

	t.Run("env vars, stdin prompt, streaming stdout/stderr, and JSON result", func(t *testing.T) {
		cmdTemplate := `
prompt=$(cat)
echo "stderr progress" >&2
echo "stdout progress: $DAG_MODEL $DAG_ROLE $DAG_READ_ONLY $DAG_WORK_DIR"
printf '{"final_text":"echoed: %s","input_tokens":123,"output_tokens":45,"cost_usd":0.009}\n' "$prompt"
`
		b, err := NewBackend("exec", cmdTemplate)
		if err != nil {
			t.Fatalf("NewBackend: %v", err)
		}

		var mu sync.Mutex
		var stdoutChunks, stderrChunks []string
		res, err := b.Run(context.Background(), RunRequest{
			WorkDir:    workDir,
			Model:      "test-model",
			Prompt:     "hello-dag",
			Role:       model.LeaseRoleVerifier,
			ReadOnly:   true,
			JSONSchema: `{"type":"object"}`,
			OnLogChunk: func(stream, text string) {
				mu.Lock()
				defer mu.Unlock()
				if stream == "stdout" {
					stdoutChunks = append(stdoutChunks, text)
				} else if stream == "stderr" {
					stderrChunks = append(stderrChunks, text)
				}
			},
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if res.ExitCode != 0 {
			t.Fatalf("ExitCode = %d, want 0", res.ExitCode)
		}
		if res.FinalText != "echoed: hello-dag" {
			t.Fatalf("FinalText = %q, want %q", res.FinalText, "echoed: hello-dag")
		}
		if res.InputTokens != 123 || res.OutputTokens != 45 || res.CostUSD != 0.009 {
			t.Fatalf("unexpected usage: %+v", res)
		}
		if len(stderrChunks) == 0 || !strings.Contains(strings.Join(stderrChunks, ""), "stderr progress") {
			t.Fatalf("expected stderr streaming, got %#v", stderrChunks)
		}
		joinedStdout := strings.Join(stdoutChunks, "")
		if !strings.Contains(joinedStdout, "test-model verifier true "+workDir) {
			t.Fatalf("expected env vars in stdout stream, got %q", joinedStdout)
		}
		if !strings.Contains(res.Transcript, "stderr progress") || !strings.Contains(res.Transcript, "echoed: hello-dag") {
			t.Fatalf("Transcript missing expected output: %q", res.Transcript)
		}
	})

	t.Run("plain text stdout fallback", func(t *testing.T) {
		b, err := NewBackend("cmd", `echo "plain output line"`)
		if err != nil {
			t.Fatalf("NewBackend: %v", err)
		}
		res, err := b.Run(context.Background(), RunRequest{WorkDir: workDir})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if res.FinalText != "plain output line" {
			t.Fatalf("FinalText = %q, want %q", res.FinalText, "plain output line")
		}
	})
}

func TestExecBackendContextCancellationKillsProcessGroup(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	// Spawn a background child sleep process, write its PID, then wait.
	// On context cancellation, killing -pgid must terminate both sh and the child sleep.
	cmdTemplate := `sleep 30 & echo $! > "` + pidFile + `"; echo "ready"; wait`

	b, err := NewBackend("exec", cmdTemplate)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readyCh := make(chan struct{}, 1)
	start := time.Now()

	doneCh := make(chan error, 1)
	go func() {
		_, runErr := b.Run(ctx, RunRequest{
			OnLogChunk: func(stream, text string) {
				if stream == "stdout" && strings.Contains(text, "ready") {
					select {
					case readyCh <- struct{}{}:
					default:
					}
				}
			},
		})
		doneCh <- runErr
	}()

	select {
	case <-readyCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for child process to start")
	}

	cancel()

	select {
	case runErr := <-doneCh:
		if runErr == nil {
			t.Fatal("expected error on cancelled context, got nil")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return promptly after context cancellation")
	}

	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}

	// Verify the grandchild sleep process was killed via process group SIGKILL.
	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read child pid file: %v", err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil {
		t.Fatalf("parse child pid %q: %v", string(rawPID), err)
	}

	// Poll briefly for OS process table cleanup.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(childPID, 0); err != nil {
			// ESRCH means child process is gone.
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	// Clean up in case of failure so we don't leak a sleep process.
	_ = syscall.Kill(childPID, syscall.SIGKILL)
	t.Fatalf("child process %d is still alive after process group SIGKILL", childPID)
}

func TestBoundedBufferTruncatesSafely(t *testing.T) {
	bb := newBoundedBuffer(10)
	bb.WriteString("123456")
	bb.WriteString("7890abcdef")
	bb.WriteString("extra")
	if got := bb.String(); got != "1234567890" {
		t.Fatalf("got %q, want %q", got, "1234567890")
	}
	if !bb.truncated {
		t.Fatal("expected truncated=true")
	}
}
