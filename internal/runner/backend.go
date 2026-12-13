package runner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/liviumuraru/dag/internal/model"
)

const (
	// maxTranscriptBytes bounds the accumulated stdout/stderr transcript to 4 MiB.
	maxTranscriptBytes = 4 * 1024 * 1024
)

// Compile-time check that NewBackend satisfies BackendFactory.
var _ BackendFactory = NewBackend

// NewBackend constructs a Backend adapter for the requested runtime name.
// Supported runtimes: "agy", "claude", "codex", and "exec" (or alias "cmd").
func NewBackend(runtimeName, cmdTemplate string) (Backend, error) {
	name := strings.ToLower(strings.TrimSpace(runtimeName))
	if name == "" && strings.TrimSpace(cmdTemplate) != "" {
		name = "exec"
	}
	switch name {
	case "agy":
		return &agyBackend{bin: envOrDefault("DAG_AGY_BIN", "agy")}, nil
	case "claude":
		return &claudeBackend{bin: envOrDefault("DAG_CLAUDE_BIN", "claude")}, nil
	case "codex":
		return &codexBackend{bin: envOrDefault("DAG_CODEX_BIN", "codex")}, nil
	case "exec", "cmd":
		if strings.TrimSpace(cmdTemplate) == "" {
			return nil, fmt.Errorf("cmdTemplate is required for %q runtime backend", name)
		}
		return &execBackend{cmdTemplate: cmdTemplate}, nil
	default:
		return nil, fmt.Errorf("unsupported runtime backend: %q", runtimeName)
	}
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func isReadOnlyRequest(req RunRequest) bool {
	return req.ReadOnly || req.Role == model.LeaseRoleVerifier
}

// boundedBuffer accumulates transcript bytes safely up to a fixed capacity.
type boundedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) WriteString(s string) {
	if s == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.buf.Len()
	if rem <= 0 {
		b.truncated = true
		return
	}
	if len(s) > rem {
		b.buf.WriteString(s[:rem])
		b.truncated = true
		return
	}
	b.buf.WriteString(s)
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// streamParser processes stdout lines from a backend CLI and produces final text and usage metrics.
type streamParser interface {
	// ParseLine consumes a single stdout line and returns an optional human-readable
	// progress chunk to forward to RunRequest.OnLogChunk.
	ParseLine(line string) (chunk string)
	// Finalize populates FinalText, InputTokens, OutputTokens, and CostUSD on res.
	Finalize(res *RunResult)
}

type procSpec struct {
	bin    string
	args   []string
	stdin  string
	env    []string
	parser streamParser
}

// runProcess executes a subprocess with process-group isolation, concurrent stdout/stderr
// streaming, bounded transcript capture, and SIGKILL cleanup on context cancellation.
func runProcess(ctx context.Context, req RunRequest, spec procSpec) (*RunResult, error) {
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(ctx, spec.bin, spec.args...)
	if req.WorkDir != "" {
		cmd.Dir = req.WorkDir
	}
	if len(spec.env) > 0 {
		cmd.Env = spec.env
	} else if len(req.Env) > 0 {
		cmd.Env = append(os.Environ(), req.Env...)
	}
	if spec.stdin != "" {
		cmd.Stdin = strings.NewReader(spec.stdin)
	}

	// Place child in its own process group so cancellation kills the entire tree.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		// Negative PID signals the entire process group.
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}
	cmd.WaitDelay = 2 * time.Second

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", spec.bin, err)
	}

	transcript := newBoundedBuffer(maxTranscriptBytes)
	var logMu sync.Mutex
	emitLog := func(stream, text string) {
		if req.OnLogChunk == nil || text == "" {
			return
		}
		logMu.Lock()
		defer logMu.Unlock()
		req.OnLogChunk(stream, text)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// Stream stdout concurrently.
	go func() {
		defer wg.Done()
		readLines(stdoutPipe, func(line string) {
			transcript.WriteString(line)
			if spec.parser != nil {
				chunk := spec.parser.ParseLine(line)
				if chunk != "" {
					emitLog("stdout", chunk)
				}
			} else {
				emitLog("stdout", line)
			}
		})
	}()

	// Stream stderr concurrently.
	go func() {
		defer wg.Done()
		readLines(stderrPipe, func(line string) {
			transcript.WriteString(line)
			emitLog("stderr", line)
		})
	}()

	// Always drain pipes before Wait to avoid missing buffered output.
	wg.Wait()
	waitErr := cmd.Wait()

	res := &RunResult{
		Transcript: transcript.String(),
	}
	if spec.parser != nil {
		spec.parser.Finalize(res)
	}

	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
		} else {
			res.ExitCode = -1
		}
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		return res, waitErr
	}

	res.ExitCode = 0
	return res, nil
}

// readLines reads lines of arbitrary length from r and invokes fn for each line.
func readLines(r io.Reader, fn func(line string)) {
	br := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := br.ReadString('\n')
		if len(line) > 0 {
			fn(line)
		}
		if err != nil {
			return
		}
	}
}

// ---------------------------------------------------------------------------
// agy backend
// ---------------------------------------------------------------------------

type agyBackend struct {
	bin string
}

func (b *agyBackend) Name() string { return "agy" }

func (b *agyBackend) buildArgs(req RunRequest) []string {
	args := []string{"--print", "--output-format", "stream-json"}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if isReadOnlyRequest(req) {
		args = append(args, "--mode", "plan")
	} else if req.Sandbox {
		args = append(args, "--sandbox")
	} else {
		args = append(args, "--mode", "auto")
	}
	if req.JSONSchema != "" {
		args = append(args, "--json-schema", req.JSONSchema)
	}
	if len(req.ExtraArgs) > 0 {
		args = append(args, req.ExtraArgs...)
	}
	args = append(args, req.Prompt)
	return args
}

func (b *agyBackend) Run(ctx context.Context, req RunRequest) (*RunResult, error) {
	parser := &agyParser{}
	return runProcess(ctx, req, procSpec{
		bin:    b.bin,
		args:   b.buildArgs(req),
		parser: parser,
	})
}

type usageStats struct {
	inputTokens  int64
	outputTokens int64
	costUSD      float64
	hasTokens    bool
	hasCost      bool
}

func (u *usageStats) applyFromMap(m map[string]any, accumulate bool) {
	in := firstInt64(m, "input_tokens", "prompt_tokens")
	out := firstInt64(m, "output_tokens", "completion_tokens")
	cost, hasCost := firstFloat64(m, "total_cost_usd", "cost_usd")

	if in > 0 || out > 0 {
		if accumulate {
			u.inputTokens += in
			u.outputTokens += out
		} else {
			u.inputTokens = in
			u.outputTokens = out
		}
		u.hasTokens = true
	}
	if hasCost {
		if accumulate {
			u.costUSD += cost
		} else {
			u.costUSD = cost
		}
		u.hasCost = true
	}

	if sub, ok := m["usage"].(map[string]any); ok {
		u.applyFromMap(sub, accumulate)
	}
	if msg, ok := m["message"].(map[string]any); ok {
		if sub, ok := msg["usage"].(map[string]any); ok {
			u.applyFromMap(sub, accumulate)
		}
	}
}

type agyParser struct {
	assistantBuf strings.Builder
	plainBuf     strings.Builder
	finalResult  string
	resultUsage  usageStats
	turnUsage    usageStats
	sawJSON      bool
}

func (p *agyParser) ParseLine(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		p.plainBuf.WriteString(line)
		return line
	}
	p.sawJSON = true

	evType, _ := obj["type"].(string)
	switch evType {
	case "result", "done":
		p.resultUsage.applyFromMap(obj, false)
		txt := firstString(obj, "result", "final_text", "text")
		if txt != "" {
			p.finalResult = txt
			if p.assistantBuf.Len() == 0 {
				return txt + "\n"
			}
		}
		return ""

	case "text", "delta", "text_delta", "assistant_delta":
		p.turnUsage.applyFromMap(obj, true)
		txt := extractDeltaText(obj)
		if txt != "" {
			p.assistantBuf.WriteString(txt)
			return txt
		}
		return ""

	case "content_block_delta":
		txt := extractDeltaText(obj)
		if txt != "" {
			p.assistantBuf.WriteString(txt)
			return txt
		}
		return ""

	case "assistant", "message":
		p.turnUsage.applyFromMap(obj, true)
		txt := extractAssistantText(obj)
		if txt != "" {
			p.assistantBuf.WriteString(txt)
			return txt + "\n"
		}
		if toolName := extractToolUseName(obj); toolName != "" {
			return fmt.Sprintf("[tool] %s\n", toolName)
		}
		return ""

	case "tool_use", "tool_call":
		if name := firstString(obj, "name", "tool", "tool_name"); name != "" {
			return fmt.Sprintf("[tool] %s\n", name)
		}
		return ""

	case "error":
		if msg := firstString(obj, "message", "error", "detail"); msg != "" {
			return fmt.Sprintf("[error] %s\n", msg)
		}
		return ""

	default:
		// Handle single JSON object responses (no "type" field) or unknown events carrying usage/result.
		p.resultUsage.applyFromMap(obj, false)
		if txt := firstString(obj, "result", "final_text", "text", "response"); txt != "" {
			p.finalResult = txt
			return txt + "\n"
		}
		return ""
	}
}

func (p *agyParser) Finalize(res *RunResult) {
	switch {
	case p.finalResult != "":
		res.FinalText = strings.TrimSpace(p.finalResult)
	case p.assistantBuf.Len() > 0:
		res.FinalText = strings.TrimSpace(p.assistantBuf.String())
	default:
		res.FinalText = strings.TrimSpace(p.plainBuf.String())
	}

	if p.resultUsage.hasTokens {
		res.InputTokens = p.resultUsage.inputTokens
		res.OutputTokens = p.resultUsage.outputTokens
	} else if p.turnUsage.hasTokens {
		res.InputTokens = p.turnUsage.inputTokens
		res.OutputTokens = p.turnUsage.outputTokens
	}

	if p.resultUsage.hasCost {
		res.CostUSD = p.resultUsage.costUSD
	} else if p.turnUsage.hasCost {
		res.CostUSD = p.turnUsage.costUSD
	}
}

// ---------------------------------------------------------------------------
// claude backend
// ---------------------------------------------------------------------------

type claudeBackend struct {
	bin string
}

func (b *claudeBackend) Name() string { return "claude" }

func (b *claudeBackend) buildArgs(req RunRequest) []string {
	args := []string{"-p", "--output-format", "stream-json", "--verbose"}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if isReadOnlyRequest(req) {
		args = append(args, "--permission-mode", "plan")
	} else if !req.Sandbox {
		args = append(args, "--permission-mode", "bypassPermissions")
	}
	if req.JSONSchema != "" {
		args = append(args, "--json-schema", req.JSONSchema)
	}
	if len(req.ExtraArgs) > 0 {
		args = append(args, req.ExtraArgs...)
	}
	args = append(args, req.Prompt)
	return args
}

func (b *claudeBackend) Run(ctx context.Context, req RunRequest) (*RunResult, error) {
	parser := &claudeParser{}
	return runProcess(ctx, req, procSpec{
		bin:    b.bin,
		args:   b.buildArgs(req),
		parser: parser,
	})
}

type claudeParser struct {
	assistantBuf strings.Builder
	plainBuf     strings.Builder
	finalResult  string
	resultUsage  usageStats
	turnUsage    usageStats
}

func (p *claudeParser) ParseLine(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		p.plainBuf.WriteString(line)
		return line
	}

	evType, _ := obj["type"].(string)
	switch evType {
	case "assistant":
		p.turnUsage.applyFromMap(obj, true)
		txt := extractAssistantText(obj)
		if txt != "" {
			if p.assistantBuf.Len() > 0 {
				p.assistantBuf.WriteString("\n")
			}
			p.assistantBuf.WriteString(txt)
			return txt + "\n"
		}
		if toolName := extractToolUseName(obj); toolName != "" {
			return fmt.Sprintf("[tool] %s\n", toolName)
		}
		return ""

	case "content_block_delta":
		txt := extractDeltaText(obj)
		if txt != "" {
			p.assistantBuf.WriteString(txt)
			return txt
		}
		return ""

	case "result":
		p.resultUsage.applyFromMap(obj, false)
		if txt := firstString(obj, "result", "final_text"); txt != "" {
			p.finalResult = txt
			if p.assistantBuf.Len() == 0 {
				return txt + "\n"
			}
		}
		return ""

	default:
		p.turnUsage.applyFromMap(obj, false)
		return ""
	}
}

func (p *claudeParser) Finalize(res *RunResult) {
	switch {
	case p.finalResult != "":
		res.FinalText = strings.TrimSpace(p.finalResult)
	case p.assistantBuf.Len() > 0:
		res.FinalText = strings.TrimSpace(p.assistantBuf.String())
	default:
		res.FinalText = strings.TrimSpace(p.plainBuf.String())
	}

	if p.resultUsage.hasTokens {
		res.InputTokens = p.resultUsage.inputTokens
		res.OutputTokens = p.resultUsage.outputTokens
	} else if p.turnUsage.hasTokens {
		res.InputTokens = p.turnUsage.inputTokens
		res.OutputTokens = p.turnUsage.outputTokens
	}

	if p.resultUsage.hasCost {
		res.CostUSD = p.resultUsage.costUSD
	} else if p.turnUsage.hasCost {
		res.CostUSD = p.turnUsage.costUSD
	}
}

// ---------------------------------------------------------------------------
// codex backend
// ---------------------------------------------------------------------------

type codexBackend struct {
	bin string
}

func (b *codexBackend) Name() string { return "codex" }

func (b *codexBackend) buildArgs(req RunRequest) []string {
	args := []string{"exec", "--json"}
	if req.Model != "" {
		args = append(args, "--model", req.Model)
	}
	if isReadOnlyRequest(req) {
		args = append(args, "--sandbox", "read-only")
	} else if req.Sandbox {
		args = append(args, "--sandbox", "workspace-write")
	} else {
		args = append(args, "--full-auto")
	}
	if len(req.ExtraArgs) > 0 {
		args = append(args, req.ExtraArgs...)
	}
	// Pass prompt via stdin.
	args = append(args, "-")
	return args
}

func (b *codexBackend) Run(ctx context.Context, req RunRequest) (*RunResult, error) {
	parser := &codexParser{}
	return runProcess(ctx, req, procSpec{
		bin:    b.bin,
		args:   b.buildArgs(req),
		stdin:  req.Prompt,
		parser: parser,
	})
}

type codexParser struct {
	messages []string
	deltaBuf strings.Builder
	plainBuf strings.Builder
	usage    usageStats
}

func (p *codexParser) ParseLine(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		p.plainBuf.WriteString(line)
		return line
	}

	evType, _ := obj["type"].(string)
	switch evType {
	case "item.completed":
		item, _ := obj["item"].(map[string]any)
		if item == nil {
			return ""
		}
		itemType, _ := item["type"].(string)
		switch itemType {
		case "agent_message", "assistant_message", "message":
			txt := extractCodexItemText(item)
			if txt != "" {
				p.messages = append(p.messages, txt)
				return txt + "\n"
			}
		case "command_execution", "mcp_tool_call":
			if cmdStr := firstString(item, "command", "tool", "name"); cmdStr != "" {
				return fmt.Sprintf("[%s] %s\n", itemType, cmdStr)
			}
		}
		return ""

	case "item.delta", "agent_message_delta", "content_block_delta":
		txt := extractDeltaText(obj)
		if txt != "" {
			p.deltaBuf.WriteString(txt)
			return txt
		}
		return ""

	case "turn.completed", "response.completed":
		p.usage.applyFromMap(obj, true)
		return ""

	case "message":
		role, _ := obj["role"].(string)
		if role == "" || role == "assistant" {
			txt := extractAssistantText(obj)
			if txt != "" {
				p.messages = append(p.messages, txt)
				return txt + "\n"
			}
		}
		return ""

	default:
		// Capture any standalone usage event.
		if _, hasUsage := obj["usage"]; hasUsage {
			p.usage.applyFromMap(obj, true)
		}
		return ""
	}
}

func (p *codexParser) Finalize(res *RunResult) {
	switch {
	case len(p.messages) > 0:
		res.FinalText = strings.TrimSpace(strings.Join(p.messages, "\n"))
	case p.deltaBuf.Len() > 0:
		res.FinalText = strings.TrimSpace(p.deltaBuf.String())
	default:
		res.FinalText = strings.TrimSpace(p.plainBuf.String())
	}

	if p.usage.hasTokens {
		res.InputTokens = p.usage.inputTokens
		res.OutputTokens = p.usage.outputTokens
	}
	if p.usage.hasCost {
		res.CostUSD = p.usage.costUSD
	}
}

func extractCodexItemText(item map[string]any) string {
	if txt := firstString(item, "text"); txt != "" {
		return txt
	}
	return extractContentText(item["content"])
}

// ---------------------------------------------------------------------------
// exec / cmd backend
// ---------------------------------------------------------------------------

type execBackend struct {
	cmdTemplate string
}

func (b *execBackend) Name() string { return "exec" }

func (b *execBackend) buildEnv(req RunRequest) []string {
	env := make([]string, 0, len(os.Environ())+len(req.Env)+5)
	env = append(env, os.Environ()...)
	env = append(env, req.Env...)
	env = append(env,
		"DAG_MODEL="+req.Model,
		"DAG_WORK_DIR="+req.WorkDir,
		"DAG_ROLE="+string(req.Role),
		"DAG_READ_ONLY="+strconv.FormatBool(isReadOnlyRequest(req)),
		"DAG_JSON_SCHEMA="+req.JSONSchema,
	)
	return env
}

func (b *execBackend) Run(ctx context.Context, req RunRequest) (*RunResult, error) {
	parser := &execParser{}
	return runProcess(ctx, req, procSpec{
		bin:    "sh",
		args:   []string{"-c", b.cmdTemplate},
		stdin:  req.Prompt,
		env:    b.buildEnv(req),
		parser: parser,
	})
}

type execParser struct {
	stdoutBuf strings.Builder
	lines     []string
}

func (p *execParser) ParseLine(line string) string {
	p.stdoutBuf.WriteString(line)
	p.lines = append(p.lines, line)
	return line
}

func (p *execParser) Finalize(res *RunResult) {
	raw := strings.TrimSpace(p.stdoutBuf.String())
	if raw == "" {
		return
	}

	// Case 1: entire stdout is a single JSON object containing known result/usage keys.
	if obj, ok := parseExecJSONObject(raw); ok {
		applyExecJSON(obj, "", res)
		return
	}

	// Case 2: trailing non-empty line is a JSON object containing known result/usage keys.
	for i := len(p.lines) - 1; i >= 0; i-- {
		trimmed := strings.TrimSpace(p.lines[i])
		if trimmed == "" {
			continue
		}
		if obj, ok := parseExecJSONObject(trimmed); ok {
			prefix := strings.TrimSpace(strings.Join(p.lines[:i], ""))
			applyExecJSON(obj, prefix, res)
			return
		}
		break
	}

	// Fallback: plain text stdout.
	res.FinalText = raw
}

func parseExecJSONObject(s string) (map[string]any, bool) {
	if !strings.HasPrefix(s, "{") || !strings.HasSuffix(s, "}") {
		return nil, false
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(s), &obj); err != nil {
		return nil, false
	}
	for _, k := range []string{"final_text", "result", "input_tokens", "output_tokens", "cost_usd", "total_cost_usd", "usage"} {
		if _, exists := obj[k]; exists {
			return obj, true
		}
	}
	return nil, false
}

func applyExecJSON(obj map[string]any, fallbackText string, res *RunResult) {
	var u usageStats
	u.applyFromMap(obj, false)
	if u.hasTokens {
		res.InputTokens = u.inputTokens
		res.OutputTokens = u.outputTokens
	}
	if u.hasCost {
		res.CostUSD = u.costUSD
	}
	if txt := firstString(obj, "final_text", "result"); txt != "" {
		res.FinalText = strings.TrimSpace(txt)
	} else {
		res.FinalText = fallbackText
	}
}

// ---------------------------------------------------------------------------
// JSON extraction helpers
// ---------------------------------------------------------------------------

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func firstInt64(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok {
			continue
		}
		switch n := v.(type) {
		case float64:
			if n != 0 {
				return int64(n)
			}
		case int64:
			if n != 0 {
				return n
			}
		case json.Number:
			if parsed, err := n.Int64(); err == nil && parsed != 0 {
				return parsed
			}
		}
	}
	return 0
}

func firstFloat64(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok {
			continue
		}
		switch n := v.(type) {
		case float64:
			return n, true
		case int64:
			return float64(n), true
		case json.Number:
			if parsed, err := n.Float64(); err == nil {
				return parsed, true
			}
		}
	}
	return 0, false
}

func extractDeltaText(obj map[string]any) string {
	if txt := firstString(obj, "text", "delta"); txt != "" {
		return txt
	}
	if delta, ok := obj["delta"].(map[string]any); ok {
		return firstString(delta, "text", "delta")
	}
	return ""
}

func extractAssistantText(obj map[string]any) string {
	if txt := firstString(obj, "text"); txt != "" {
		return txt
	}
	if msg, ok := obj["message"].(map[string]any); ok {
		if txt := extractContentText(msg["content"]); txt != "" {
			return txt
		}
		if txt := firstString(msg, "text"); txt != "" {
			return txt
		}
	}
	return extractContentText(obj["content"])
}

func extractContentText(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			block, ok := item.(map[string]any)
			if !ok {
				continue
			}
			bType, _ := block["type"].(string)
			if bType == "" || bType == "text" || bType == "output_text" {
				if txt := firstString(block, "text"); txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		return strings.Join(parts, "")
	default:
		return ""
	}
}

func extractToolUseName(obj map[string]any) string {
	if msg, ok := obj["message"].(map[string]any); ok {
		if blocks, ok := msg["content"].([]any); ok {
			for _, item := range blocks {
				block, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if bType, _ := block["type"].(string); bType == "tool_use" {
					if name := firstString(block, "name"); name != "" {
						return name
					}
				}
			}
		}
	}
	return ""
}
