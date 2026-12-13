package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

const (
	defaultWorkerWait        = 5 * time.Second
	defaultMinHeartbeat      = 2 * time.Second
	defaultLeaseTTLSec       = 60
	defaultLogFlushInterval  = 400 * time.Millisecond
	defaultLogFlushMaxBytes  = 4096
	defaultRoleBothPollStep  = 250 * time.Millisecond
	defaultIdleBackoff       = 50 * time.Millisecond
	maxFailureTranscriptTail = 2000
	maxAgentOutputSummaryLen = 240
)

// Worker executes a single fenced claim-execute-submit loop against a dag API.
type Worker struct {
	api     API
	cfg     WorkerConfig
	backend Backend

	// Overridable timing knobs for deterministic unit tests.
	minHeartbeatInterval time.Duration
	heartbeatInterval    time.Duration
	logFlushInterval     time.Duration
	logFlushMaxBytes     int
}

// NewWorker validates cfg, constructs the configured Backend, and returns a ready Worker.
func NewWorker(api API, cfg WorkerConfig) (*Worker, error) {
	if api == nil {
		return nil, model.NewValidationError("worker api is required")
	}
	if cfg.BackendFactory == nil {
		return nil, model.NewValidationError("worker BackendFactory is required")
	}
	if cfg.Prompter == nil {
		return nil, model.NewValidationError("worker Prompter is required")
	}

	if strings.TrimSpace(cfg.WorkerID) == "" {
		cfg.WorkerID = "w-" + uuid.NewString()[:8]
	}
	if cfg.Role == "" {
		cfg.Role = model.LeaseRoleExecutor
	}
	if cfg.Role != model.LeaseRoleExecutor && cfg.Role != model.LeaseRoleVerifier && cfg.Role != RoleBoth {
		return nil, model.NewValidationError("invalid worker role %q", cfg.Role)
	}
	if cfg.Tier == "" {
		cfg.Tier = model.TierStandard
	}
	if !cfg.Tier.Valid() {
		return nil, model.NewValidationError("invalid worker tier %q", cfg.Tier)
	}
	if cfg.Wait <= 0 {
		cfg.Wait = defaultWorkerWait
	}
	if strings.TrimSpace(cfg.StagingRoot) == "" {
		cfg.StagingRoot = filepath.Join(os.TempDir(), "dag-runner-staging")
	}
	if cfg.LogWriter == nil {
		cfg.LogWriter = io.Discard
	}

	backend, err := cfg.BackendFactory(cfg.Runtime, cfg.CmdTemplate)
	if err != nil {
		return nil, fmt.Errorf("create backend %q: %w", cfg.Runtime, err)
	}
	if backend == nil {
		return nil, model.NewValidationError("BackendFactory returned nil backend")
	}
	if strings.TrimSpace(cfg.Runtime) == "" {
		cfg.Runtime = backend.Name()
	}

	return &Worker{
		api:                  api,
		cfg:                  cfg,
		backend:              backend,
		minHeartbeatInterval: defaultMinHeartbeat,
		logFlushInterval:     defaultLogFlushInterval,
		logFlushMaxBytes:     defaultLogFlushMaxBytes,
	}, nil
}

// Run loops claiming and executing leases until ctx is cancelled, Once finishes a task,
// or MaxTasks is reached.
func (w *Worker) Run(ctx context.Context) error {
	handledCount := 0
	for {
		if ctx.Err() != nil {
			return nil
		}

		iterStart := time.Now()
		handled, err := w.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if handled {
			handledCount++
			if w.cfg.Once {
				return nil
			}
			if w.cfg.MaxTasks > 0 && handledCount >= w.cfg.MaxTasks {
				return nil
			}
			continue
		}

		// Prevent tight spin loops if Claim returns NoWorkError immediately.
		if time.Since(iterStart) < defaultIdleBackoff {
			timer := time.NewTimer(defaultIdleBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	}
}

// RunOnce attempts to claim a single lease and execute it.
// Returns (false, nil) when no matching work is available (*model.NoWorkError).
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	claim, err := w.claimNext(ctx)
	if err != nil {
		var noWork *model.NoWorkError
		if errors.As(err, &noWork) {
			return false, nil
		}
		return false, err
	}

	if err := w.executeClaim(ctx, claim); err != nil {
		return true, err
	}
	return true, nil
}

func (w *Worker) claimNext(ctx context.Context) (*router.ClaimResponse, error) {
	baseReq := router.ClaimRequest{
		GraphID:      w.cfg.GraphID,
		WorkerID:     w.cfg.WorkerID,
		Runtime:      w.cfg.Runtime,
		Model:        w.cfg.Model,
		Tier:         w.cfg.Tier,
		Capabilities: w.cfg.Caps,
		MaxConc:      1,
	}

	if w.cfg.Role != RoleBoth {
		baseReq.Role = w.cfg.Role
		return w.api.Claim(ctx, baseReq, w.cfg.Wait)
	}

	// RoleBoth: alternate executor and verifier claims up to w.cfg.Wait.
	deadline := time.Now().Add(w.cfg.Wait)
	roles := []model.LeaseRole{model.LeaseRoleExecutor, model.LeaseRoleVerifier}
	for {
		for _, role := range roles {
			req := baseReq
			req.Role = role
			resp, err := w.api.Claim(ctx, req, 0)
			if err == nil {
				return resp, nil
			}
			var noWork *model.NoWorkError
			if !errors.As(err, &noWork) {
				return nil, err
			}
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, &model.NoWorkError{Message: "no eligible executor or verifier work available"}
		}
		sleepDur := min(remaining, defaultRoleBothPollStep)
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *Worker) executeClaim(ctx context.Context, claim *router.ClaimResponse) error {
	lease := claim.Lease
	stagingDir := filepath.Join(w.cfg.StagingRoot, lease.LeaseID)
	defer os.RemoveAll(stagingDir)

	w.logf("[%s/%s] claimed %s lease %s (token=%d, attempt=%d, model=%s)\n",
		claim.GraphID, claim.NodeID, lease.Role, lease.LeaseID, lease.FencingToken, claim.Attempt, w.cfg.Model)

	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()

	// Start background heartbeat loop at max(2s, ttl/3).
	ttlSec := int(lease.ExpiresAt - lease.ClaimedAt)
	if ttlSec <= 0 {
		ttlSec = defaultLeaseTTLSec
	}
	hbInterval := w.heartbeatInterval
	if hbInterval <= 0 {
		hbInterval = (time.Duration(ttlSec) * time.Second) / 3
		if hbInterval < w.minHeartbeatInterval {
			hbInterval = w.minHeartbeatInterval
		}
	}

	var revoked atomic.Bool
	hbCtx, cancelHB := context.WithCancel(execCtx)
	var hbWg sync.WaitGroup
	hbWg.Add(1)
	go func() {
		defer hbWg.Done()
		ticker := time.NewTicker(hbInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				_, err := w.api.Heartbeat(hbCtx, lease.LeaseID, lease.FencingToken, ttlSec)
				if err != nil {
					var revErr *model.LeaseRevokedError
					if errors.As(err, &revErr) {
						revoked.Store(true)
						w.logf("[%s/%s] lease %s revoked during heartbeat; cancelling execution\n",
							claim.GraphID, claim.NodeID, lease.LeaseID)
						cancelExec()
						return
					}
					if hbCtx.Err() == nil {
						w.logf("[%s/%s] heartbeat error: %v\n", claim.GraphID, claim.NodeID, err)
					}
				}
			}
		}
	}()
	defer func() {
		cancelHB()
		hbWg.Wait()
	}()

	// Hydrate inputs and build contract-scoped prompt.
	prep, err := w.cfg.Prompter.Prepare(execCtx, w.api, claim, w.cfg.StagingRoot)
	if revoked.Load() {
		return nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		w.failLease(ctx, claim, model.FailureInfraOrTimeout, "prepare_failed", err.Error())
		return nil
	}
	if prep.StagingDir != "" && prep.StagingDir != stagingDir {
		defer os.RemoveAll(prep.StagingDir)
	}

	// Enforce per-node execution timeout if specified.
	runCtx := execCtx
	var cancelRun context.CancelFunc
	var runTimeout time.Duration
	if claim.Contract.Execution.TimeoutSec > 0 {
		runTimeout = time.Duration(claim.Contract.Execution.TimeoutSec) * time.Second
		runCtx, cancelRun = context.WithTimeout(execCtx, runTimeout)
		defer cancelRun()
	}

	// Set up throttled live log streaming.
	chunker := newLogChunker(w.api, claim.GraphID, claim.NodeID, lease.LeaseID, w.logFlushInterval, w.logFlushMaxBytes)

	workDir := prep.WorkDir
	if workDir == "" {
		workDir = claim.WorkspaceDir
	}

	req := RunRequest{
		WorkDir:    workDir,
		Model:      w.cfg.Model,
		Prompt:     prep.Prompt,
		Role:       lease.Role,
		ReadOnly:   prep.ReadOnly || lease.Role == model.LeaseRoleVerifier,
		Sandbox:    w.cfg.Sandbox,
		JSONSchema: prep.JSONSchema,
		Timeout:    runTimeout,
		ExtraArgs:  w.cfg.ExtraArgs,
		OnLogChunk: chunker.Write,
	}

	res, runErr := w.backend.Run(runCtx, req)
	chunker.Close()

	// If lease was revoked mid-flight, discard everything and do not submit or fail.
	if revoked.Load() {
		return nil
	}
	// If the worker itself was shut down by parent context, exit without submitting.
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if res == nil {
		res = &RunResult{}
	}

	if runErr != nil || res.ExitCode != 0 {
		reason := "backend_error"
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			reason = "execution_timeout"
		}
		detail := formatBackendFailureDetail(runErr, res)
		w.failLease(ctx, claim, model.FailureInfraOrTimeout, reason, detail)
		return nil
	}

	agentOut := selectAgentOutput(res)
	agentSummary := summarizeAgentOutput(res)

	if lease.Role == model.LeaseRoleVerifier {
		report, parseErr := w.cfg.Prompter.ParseVerifyReport(res.FinalText)
		if parseErr != nil {
			detail := fmt.Sprintf("failed to parse verifier report: %v\noutput tail:\n%s",
				parseErr, tailString(agentOut, maxFailureTranscriptTail))
			w.failLease(ctx, claim, model.FailureInfraOrTimeout, "verify_report_parse_failed", detail)
			return nil
		}

		_, err := w.api.VerifyReport(ctx, claim.NodeID, router.VerifyReportRequest{
			LeaseID:            lease.LeaseID,
			FencingToken:       lease.FencingToken,
			Report:             *report,
			CostUSD:            res.CostUSD,
			AgentOutput:        agentOut,
			AgentOutputSummary: agentSummary,
		})
		if err != nil {
			var revErr *model.LeaseRevokedError
			if errors.As(err, &revErr) {
				w.logf("[%s/%s] lease %s revoked before verify report submission\n", claim.GraphID, claim.NodeID, lease.LeaseID)
				return nil
			}
			return fmt.Errorf("submit verify report for %s/%s: %w", claim.GraphID, claim.NodeID, err)
		}
		w.logf("[%s/%s] verify report submitted (passed=%v)\n", claim.GraphID, claim.NodeID, report.Passed)
		return nil
	}

	// Executor role: collect outputs or detect BLOCKED_BY_SPEC signal.
	artifacts, blocked, collectErr := w.cfg.Prompter.CollectExecutorOutputs(prep, claim)
	if blocked != nil {
		reason := blocked.Reason
		if strings.TrimSpace(reason) == "" {
			reason = "blocked_by_spec"
		}
		w.failLease(ctx, claim, model.FailureBlockedBySpec, reason, blocked.Detail)
		return nil
	}
	if collectErr != nil {
		w.failLease(ctx, claim, model.FailureInfraOrTimeout, "collect_outputs_failed", collectErr.Error())
		return nil
	}

	commitWorktree := claim.Contract.Kind == model.NodeKindCode || claim.Contract.Kind == model.NodeKindMerge
	subResp, err := w.api.Submit(ctx, router.SubmitRequest{
		LeaseID:            lease.LeaseID,
		FencingToken:       lease.FencingToken,
		CommitWorktree:     commitWorktree,
		Artifacts:          artifacts,
		InputTokens:        res.InputTokens,
		OutputTokens:       res.OutputTokens,
		CostUSD:            res.CostUSD,
		AgentOutput:        agentOut,
		AgentOutputSummary: agentSummary,
	})
	if err != nil {
		var revErr *model.LeaseRevokedError
		if errors.As(err, &revErr) {
			w.logf("[%s/%s] lease %s revoked before submit\n", claim.GraphID, claim.NodeID, lease.LeaseID)
			return nil
		}
		return fmt.Errorf("submit lease %s for %s/%s: %w", lease.LeaseID, claim.GraphID, claim.NodeID, err)
	}
	w.logf("[%s/%s] submitted (passed=%v, state=%s)\n", claim.GraphID, claim.NodeID, subResp.Passed, subResp.State)
	return nil
}

func (w *Worker) failLease(ctx context.Context, claim *router.ClaimResponse, class model.FailureClass, reason, detail string) {
	_, err := w.api.FailLease(ctx, router.FailRequest{
		LeaseID:      claim.Lease.LeaseID,
		FencingToken: claim.Lease.FencingToken,
		Class:        class,
		Reason:       reason,
		Detail:       detail,
	})
	if err != nil {
		var revErr *model.LeaseRevokedError
		if errors.As(err, &revErr) {
			w.logf("[%s/%s] lease %s already revoked during fail report\n", claim.GraphID, claim.NodeID, claim.Lease.LeaseID)
			return
		}
		w.logf("[%s/%s] fail lease error: %v\n", claim.GraphID, claim.NodeID, err)
	}
}

func (w *Worker) logf(format string, args ...any) {
	if w.cfg.LogWriter != nil {
		_, _ = fmt.Fprintf(w.cfg.LogWriter, format, args...)
	}
}

func selectAgentOutput(res *RunResult) string {
	if res == nil {
		return ""
	}
	if res.Transcript != "" {
		return res.Transcript
	}
	return res.FinalText
}

func summarizeAgentOutput(res *RunResult) string {
	if res == nil {
		return ""
	}
	s := strings.TrimSpace(res.FinalText)
	if s == "" {
		s = strings.TrimSpace(res.Transcript)
	}
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	if len(s) > maxAgentOutputSummaryLen {
		return s[:maxAgentOutputSummaryLen] + "..."
	}
	return s
}

func formatBackendFailureDetail(runErr error, res *RunResult) string {
	var parts []string
	if runErr != nil {
		parts = append(parts, fmt.Sprintf("error: %v", runErr))
	}
	if res != nil && res.ExitCode != 0 {
		parts = append(parts, fmt.Sprintf("exit_code: %d", res.ExitCode))
	}
	if tail := tailString(selectAgentOutput(res), maxFailureTranscriptTail); tail != "" {
		parts = append(parts, "transcript_tail:\n"+tail)
	}
	return strings.Join(parts, "\n")
}

func tailString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return s[len(s)-maxLen:]
}

// logChunker batches live log chunks per stream and flushes them to API.PostLog
// every flushInterval or whenever a stream buffer reaches maxBytes, plus a final flush on Close.
type logChunker struct {
	api      API
	graphID  string
	nodeID   string
	leaseID  string
	maxBytes int

	mu     sync.Mutex
	bufs   map[string]*strings.Builder
	closed bool

	stopCh chan struct{}
	doneCh chan struct{}
}

func newLogChunker(api API, graphID, nodeID, leaseID string, flushInterval time.Duration, maxBytes int) *logChunker {
	if flushInterval <= 0 {
		flushInterval = defaultLogFlushInterval
	}
	if maxBytes <= 0 {
		maxBytes = defaultLogFlushMaxBytes
	}
	c := &logChunker{
		api:      api,
		graphID:  graphID,
		nodeID:   nodeID,
		leaseID:  leaseID,
		maxBytes: maxBytes,
		bufs:     make(map[string]*strings.Builder),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	go c.loop(flushInterval)
	return c
}

func (c *logChunker) loop(interval time.Duration) {
	defer close(c.doneCh)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopCh:
			c.flushAll()
			return
		case <-ticker.C:
			c.flushAll()
		}
	}
}

func (c *logChunker) Write(stream, text string) {
	if text == "" {
		return
	}
	if stream == "" {
		stream = "stdout"
	}

	var toFlush string
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	b, ok := c.bufs[stream]
	if !ok {
		b = &strings.Builder{}
		c.bufs[stream] = b
	}
	b.WriteString(text)
	if b.Len() >= c.maxBytes {
		toFlush = b.String()
		b.Reset()
	}
	c.mu.Unlock()

	if toFlush != "" {
		c.post(stream, toFlush)
	}
}

func (c *logChunker) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()

	close(c.stopCh)
	<-c.doneCh
}

func (c *logChunker) flushAll() {
	type pending struct {
		stream string
		text   string
	}
	var batch []pending

	c.mu.Lock()
	for stream, b := range c.bufs {
		if b.Len() > 0 {
			batch = append(batch, pending{stream: stream, text: b.String()})
			b.Reset()
		}
	}
	c.mu.Unlock()

	for _, item := range batch {
		c.post(item.stream, item.text)
	}
}

func (c *logChunker) post(stream, text string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.api.PostLog(ctx, c.graphID, c.nodeID, c.leaseID, stream, text)
}
