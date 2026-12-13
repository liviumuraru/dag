package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

type postedLog struct {
	GraphID string
	NodeID  string
	LeaseID string
	Stream  string
	Text    string
}

type mockAPI struct {
	mu sync.Mutex

	applyPlanFn    func(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error)
	getGraphFn     func(ctx context.Context, graphID string) (*model.GraphSnapshot, error)
	claimFn        func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error)
	heartbeatFn    func(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error)
	submitFn       func(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error)
	verifyReportFn func(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error)
	failLeaseFn    func(ctx context.Context, req router.FailRequest) (*model.Node, error)
	getArtifactFn  func(ctx context.Context, hash string) ([]byte, error)
	postLogFn      func(ctx context.Context, graphID, nodeID, leaseID, stream, text string) error
	gitApplyFn     func(ctx context.Context, graphID, branch string) (map[string]any, error)

	claimCalls        []router.ClaimRequest
	heartbeatCount    atomic.Int32
	submitCalls       []router.SubmitRequest
	verifyReportCalls []router.VerifyReportRequest
	failCalls         []router.FailRequest
	logs              []postedLog
	gitApplyCalled    atomic.Bool
}

func (m *mockAPI) ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error) {
	if m.applyPlanFn != nil {
		return m.applyPlanFn(ctx, graphID, repoRoot, actorID, plan)
	}
	return &model.MutateResult{GraphID: graphID, NewVersion: 1}, nil
}

func (m *mockAPI) GetGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	if m.getGraphFn != nil {
		return m.getGraphFn(ctx, graphID)
	}
	return &model.GraphSnapshot{Graph: model.Graph{GraphID: graphID}}, nil
}

func (m *mockAPI) Claim(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
	m.mu.Lock()
	m.claimCalls = append(m.claimCalls, req)
	m.mu.Unlock()
	if m.claimFn != nil {
		return m.claimFn(ctx, req, wait)
	}
	return nil, &model.NoWorkError{Message: "no work"}
}

func (m *mockAPI) Heartbeat(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error) {
	m.heartbeatCount.Add(1)
	if m.heartbeatFn != nil {
		return m.heartbeatFn(ctx, leaseID, token, extendSec)
	}
	return &model.Lease{LeaseID: leaseID, FencingToken: token, Status: model.LeaseStatusActive}, nil
}

func (m *mockAPI) Submit(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error) {
	m.mu.Lock()
	m.submitCalls = append(m.submitCalls, req)
	m.mu.Unlock()
	if m.submitFn != nil {
		return m.submitFn(ctx, req)
	}
	return &router.SubmitResponse{State: model.StateDone, Passed: true}, nil
}

func (m *mockAPI) VerifyReport(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error) {
	m.mu.Lock()
	m.verifyReportCalls = append(m.verifyReportCalls, req)
	m.mu.Unlock()
	if m.verifyReportFn != nil {
		return m.verifyReportFn(ctx, nodeID, req)
	}
	return &router.SubmitResponse{NodeID: nodeID, State: model.StateDone, Passed: req.Report.Passed}, nil
}

func (m *mockAPI) FailLease(ctx context.Context, req router.FailRequest) (*model.Node, error) {
	m.mu.Lock()
	m.failCalls = append(m.failCalls, req)
	m.mu.Unlock()
	if m.failLeaseFn != nil {
		return m.failLeaseFn(ctx, req)
	}
	return &model.Node{State: model.StateFailed}, nil
}

func (m *mockAPI) GetArtifact(ctx context.Context, hash string) ([]byte, error) {
	if m.getArtifactFn != nil {
		return m.getArtifactFn(ctx, hash)
	}
	return nil, nil
}

func (m *mockAPI) PostLog(ctx context.Context, graphID, nodeID, leaseID, stream, text string) error {
	m.mu.Lock()
	m.logs = append(m.logs, postedLog{
		GraphID: graphID,
		NodeID:  nodeID,
		LeaseID: leaseID,
		Stream:  stream,
		Text:    text,
	})
	m.mu.Unlock()
	if m.postLogFn != nil {
		return m.postLogFn(ctx, graphID, nodeID, leaseID, stream, text)
	}
	return nil
}

func (m *mockAPI) GitApply(ctx context.Context, graphID, branch string) (map[string]any, error) {
	m.gitApplyCalled.Store(true)
	if m.gitApplyFn != nil {
		return m.gitApplyFn(ctx, graphID, branch)
	}
	return map[string]any{"branch": "dag-out/" + graphID}, nil
}

type mockBackend struct {
	name  string
	runFn func(ctx context.Context, req RunRequest) (*RunResult, error)
}

func (b *mockBackend) Name() string {
	if b.name != "" {
		return b.name
	}
	return "mock"
}

func (b *mockBackend) Run(ctx context.Context, req RunRequest) (*RunResult, error) {
	if b.runFn != nil {
		return b.runFn(ctx, req)
	}
	return &RunResult{FinalText: "ok", Transcript: "full transcript"}, nil
}

type mockPrompter struct {
	prepareFn     func(ctx context.Context, api API, claim *router.ClaimResponse, stagingRoot string) (*PreparedRun, error)
	collectFn     func(prep *PreparedRun, claim *router.ClaimResponse) ([]router.SubmitArtifactSpec, *BlockedSignal, error)
	parseVerifyFn func(finalText string) (*model.VerifyReport, error)
}

func (p *mockPrompter) Prepare(ctx context.Context, api API, claim *router.ClaimResponse, stagingRoot string) (*PreparedRun, error) {
	if p.prepareFn != nil {
		return p.prepareFn(ctx, api, claim, stagingRoot)
	}
	dir := filepath.Join(stagingRoot, claim.Lease.LeaseID)
	_ = os.MkdirAll(dir, 0o755)
	return &PreparedRun{
		Prompt:     "do task " + claim.NodeID,
		WorkDir:    claim.WorkspaceDir,
		StagingDir: dir,
		InputDir:   filepath.Join(dir, "in"),
		OutputDir:  filepath.Join(dir, "out"),
	}, nil
}

func (p *mockPrompter) CollectExecutorOutputs(prep *PreparedRun, claim *router.ClaimResponse) ([]router.SubmitArtifactSpec, *BlockedSignal, error) {
	if p.collectFn != nil {
		return p.collectFn(prep, claim)
	}
	return nil, nil, nil
}

func (p *mockPrompter) ParseVerifyReport(finalText string) (*model.VerifyReport, error) {
	if p.parseVerifyFn != nil {
		return p.parseVerifyFn(finalText)
	}
	return &model.VerifyReport{Passed: true, Summary: "looks good"}, nil
}

func TestWorkerBackgroundHeartbeat(t *testing.T) {
	now := time.Now().Unix()
	api := &mockAPI{
		claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
			return &router.ClaimResponse{
				GraphID: "g1",
				NodeID:  "n1",
				Attempt: 1,
				Lease: model.Lease{
					LeaseID:      "lease-hb-1",
					GraphID:      "g1",
					NodeID:       "n1",
					Role:         model.LeaseRoleExecutor,
					FencingToken: 7,
					ClaimedAt:    now,
					ExpiresAt:    now + 60,
					Status:       model.LeaseStatusActive,
				},
				Contract: model.Contract{
					ID:   "n1",
					Kind: model.NodeKindCode,
				},
			}, nil
		},
	}

	backend := &mockBackend{
		runFn: func(ctx context.Context, req RunRequest) (*RunResult, error) {
			time.Sleep(120 * time.Millisecond)
			return &RunResult{
				FinalText:    "done",
				Transcript:   "transcript-hb",
				InputTokens:  100,
				OutputTokens: 50,
				CostUSD:      0.02,
			}, nil
		},
	}

	stagingRoot := t.TempDir()
	w, err := NewWorker(api, WorkerConfig{
		GraphID:     "g1",
		WorkerID:    "w-hb",
		Role:        model.LeaseRoleExecutor,
		Tier:        model.TierStandard,
		Model:       "test-model",
		StagingRoot: stagingRoot,
		BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
			return backend, nil
		},
		Prompter: &mockPrompter{},
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	w.heartbeatInterval = 25 * time.Millisecond

	handled, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if !handled {
		t.Fatalf("expected handled=true")
	}

	if got := api.heartbeatCount.Load(); got < 2 {
		t.Fatalf("expected at least 2 heartbeats during slow execution, got %d", got)
	}
	if len(api.submitCalls) != 1 {
		t.Fatalf("expected 1 submit call, got %d", len(api.submitCalls))
	}
	sub := api.submitCalls[0]
	if !sub.CommitWorktree {
		t.Fatalf("expected CommitWorktree=true for code node")
	}
	if sub.AgentOutput != "transcript-hb" || sub.InputTokens != 100 || sub.OutputTokens != 50 {
		t.Fatalf("unexpected submit payload: %+v", sub)
	}
	if _, err := os.Stat(filepath.Join(stagingRoot, "lease-hb-1")); !os.IsNotExist(err) {
		t.Fatalf("expected staging dir to be cleaned up")
	}
}

func TestWorkerLeaseRevokedCancelsBackendAndSkipsSubmit(t *testing.T) {
	now := time.Now().Unix()
	api := &mockAPI{
		claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
			return &router.ClaimResponse{
				GraphID: "g1",
				NodeID:  "n1",
				Attempt: 1,
				Lease: model.Lease{
					LeaseID:      "lease-rev-1",
					GraphID:      "g1",
					NodeID:       "n1",
					Role:         model.LeaseRoleExecutor,
					FencingToken: 3,
					ClaimedAt:    now,
					ExpiresAt:    now + 60,
					Status:       model.LeaseStatusActive,
				},
				Contract: model.Contract{
					ID:   "n1",
					Kind: model.NodeKindGeneric,
				},
			}, nil
		},
		heartbeatFn: func(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error) {
			return nil, &model.LeaseRevokedError{LeaseID: leaseID, Message: "preempted by mutation"}
		},
	}

	var backendCtxCancelled atomic.Bool
	backend := &mockBackend{
		runFn: func(ctx context.Context, req RunRequest) (*RunResult, error) {
			select {
			case <-ctx.Done():
				backendCtxCancelled.Store(true)
				return nil, ctx.Err()
			case <-time.After(2 * time.Second):
				return &RunResult{FinalText: "should not complete"}, nil
			}
		},
	}

	w, err := NewWorker(api, WorkerConfig{
		GraphID:     "g1",
		WorkerID:    "w-rev",
		Role:        model.LeaseRoleExecutor,
		Tier:        model.TierStandard,
		StagingRoot: t.TempDir(),
		BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
			return backend, nil
		},
		Prompter: &mockPrompter{},
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	w.heartbeatInterval = 15 * time.Millisecond

	handled, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("expected clean nil error on lease revocation, got: %v", err)
	}
	if !handled {
		t.Fatalf("expected handled=true")
	}
	if !backendCtxCancelled.Load() {
		t.Fatalf("expected backend ctx to be cancelled immediately on LeaseRevokedError")
	}
	if len(api.submitCalls) != 0 {
		t.Fatalf("expected 0 Submit calls after lease revocation, got %d", len(api.submitCalls))
	}
	if len(api.failCalls) != 0 {
		t.Fatalf("expected 0 FailLease calls after lease revocation, got %d", len(api.failCalls))
	}
}

func TestWorkerThrottledLogStreaming(t *testing.T) {
	now := time.Now().Unix()
	api := &mockAPI{
		claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
			return &router.ClaimResponse{
				GraphID: "g1",
				NodeID:  "n-log",
				Attempt: 1,
				Lease: model.Lease{
					LeaseID:      "lease-log-1",
					GraphID:      "g1",
					NodeID:       "n-log",
					Role:         model.LeaseRoleExecutor,
					FencingToken: 1,
					ClaimedAt:    now,
					ExpiresAt:    now + 60,
					Status:       model.LeaseStatusActive,
				},
				Contract: model.Contract{
					ID:   "n-log",
					Kind: model.NodeKindGeneric,
				},
			}, nil
		},
	}

	bigChunk := strings.Repeat("x", 4100)
	backend := &mockBackend{
		runFn: func(ctx context.Context, req RunRequest) (*RunResult, error) {
			if req.OnLogChunk == nil {
				t.Errorf("expected OnLogChunk callback to be set")
				return &RunResult{}, nil
			}
			// Small chunks batched until interval flush.
			req.OnLogChunk("stdout", "hello ")
			req.OnLogChunk("stdout", "world\n")
			time.Sleep(60 * time.Millisecond)

			// Chunk exceeding 4KB triggers immediate flush.
			req.OnLogChunk("stderr", bigChunk)

			// Trailing chunk flushed on Close().
			req.OnLogChunk("stdout", "final-line")
			return &RunResult{FinalText: "ok"}, nil
		},
	}

	w, err := NewWorker(api, WorkerConfig{
		GraphID:     "g1",
		WorkerID:    "w-log",
		Role:        model.LeaseRoleExecutor,
		Tier:        model.TierStandard,
		StagingRoot: t.TempDir(),
		BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
			return backend, nil
		},
		Prompter: &mockPrompter{},
	})
	if err != nil {
		t.Fatalf("NewWorker failed: %v", err)
	}
	w.logFlushInterval = 30 * time.Millisecond

	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}

	api.mu.Lock()
	logs := append([]postedLog(nil), api.logs...)
	api.mu.Unlock()

	if len(logs) < 3 {
		t.Fatalf("expected at least 3 flushed log chunks (interval + 4KB + final), got %d: %+v", len(logs), logs)
	}

	var stdoutAll, stderrAll strings.Builder
	for _, l := range logs {
		if l.GraphID != "g1" || l.NodeID != "n-log" || l.LeaseID != "lease-log-1" {
			t.Fatalf("unexpected log metadata: %+v", l)
		}
		switch l.Stream {
		case "stdout":
			stdoutAll.WriteString(l.Text)
		case "stderr":
			stderrAll.WriteString(l.Text)
		}
	}
	if stdoutAll.String() != "hello world\nfinal-line" {
		t.Fatalf("unexpected combined stdout: %q", stdoutAll.String())
	}
	if stderrAll.String() != bigChunk {
		t.Fatalf("unexpected stderr length: got %d want %d", stderrAll.Len(), len(bigChunk))
	}
}

func TestWorkerBlockedBySpecAndVerifierFailure(t *testing.T) {
	now := time.Now().Unix()

	t.Run("blocked_by_spec", func(t *testing.T) {
		api := &mockAPI{
			claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
				return &router.ClaimResponse{
					GraphID: "g1",
					NodeID:  "n-blocked",
					Lease: model.Lease{
						LeaseID:      "lease-blk",
						Role:         model.LeaseRoleExecutor,
						FencingToken: 2,
						ClaimedAt:    now,
						ExpiresAt:    now + 60,
					},
					Contract: model.Contract{ID: "n-blocked", Kind: model.NodeKindCode},
				}, nil
			},
		}
		w, err := NewWorker(api, WorkerConfig{
			GraphID:     "g1",
			StagingRoot: t.TempDir(),
			BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
				return &mockBackend{}, nil
			},
			Prompter: &mockPrompter{
				collectFn: func(prep *PreparedRun, claim *router.ClaimResponse) ([]router.SubmitArtifactSpec, *BlockedSignal, error) {
					return nil, &BlockedSignal{Reason: "missing_interface", Detail: "foo.go not in write_scope"}, nil
				},
			},
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if _, err := w.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce failed: %v", err)
		}
		if len(api.failCalls) != 1 || api.failCalls[0].Class != model.FailureBlockedBySpec {
			t.Fatalf("expected BLOCKED_BY_SPEC fail call, got %+v", api.failCalls)
		}
	})

	t.Run("verifier_parse_error", func(t *testing.T) {
		api := &mockAPI{
			claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
				return &router.ClaimResponse{
					GraphID: "g1",
					NodeID:  "n-ver",
					Lease: model.Lease{
						LeaseID:      "lease-ver",
						Role:         model.LeaseRoleVerifier,
						FencingToken: 4,
						ClaimedAt:    now,
						ExpiresAt:    now + 60,
					},
					Contract: model.Contract{ID: "n-ver", Kind: model.NodeKindCode},
				}, nil
			},
		}
		w, err := NewWorker(api, WorkerConfig{
			GraphID:     "g1",
			Role:        model.LeaseRoleVerifier,
			StagingRoot: t.TempDir(),
			BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
				return &mockBackend{runFn: func(ctx context.Context, req RunRequest) (*RunResult, error) {
					return &RunResult{FinalText: "not valid json"}, nil
				}}, nil
			},
			Prompter: &mockPrompter{
				parseVerifyFn: func(finalText string) (*model.VerifyReport, error) {
					return nil, errors.New("invalid JSON")
				},
			},
		})
		if err != nil {
			t.Fatalf("NewWorker failed: %v", err)
		}
		if _, err := w.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce failed: %v", err)
		}
		if len(api.failCalls) != 1 || api.failCalls[0].Class != model.FailureInfraOrTimeout {
			t.Fatalf("expected INFRA_OR_TIMEOUT fail call on verify parse error, got %+v", api.failCalls)
		}
	})
}

func TestPoolRunFinishesCleanlyOnDoneWithTierAndVerifierRouting(t *testing.T) {
	now := time.Now().Unix()

	var mu sync.Mutex
	nodes := map[string]*model.Node{
		"n-fast": {
			GraphID:          "g-done",
			NodeID:           "n-fast",
			Kind:             model.NodeKindCode,
			State:            model.StateReady,
			EffectiveMinTier: model.TierFast,
			Contract: model.Contract{
				ID:   "n-fast",
				Kind: model.NodeKindCode,
				Execution: model.ExecutionSpec{
					MinTier:              model.TierFast,
					RequiredCapabilities: []string{"code:go"},
				},
			},
		},
		"n-verify": {
			GraphID:          "g-done",
			NodeID:           "n-verify",
			Kind:             model.NodeKindCode,
			State:            model.StateReady,
			EffectiveMinTier: model.TierStandard,
			Contract: model.Contract{
				ID:   "n-verify",
				Kind: model.NodeKindCode,
				Execution: model.ExecutionSpec{
					MinTier: model.TierStandard,
				},
				Verification: model.VerificationSpec{
					Semantic: &model.SemanticGate{
						Required:         true,
						ForbidSameWorker: true,
						MinTier:          model.TierFrontier,
					},
				},
			},
		},
	}

	claimedModels := make(map[string]string)
	claimedWorkers := make(map[string]string)

	api := &mockAPI{
		getGraphFn: func(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
			mu.Lock()
			defer mu.Unlock()
			snap := &model.GraphSnapshot{
				Graph: model.Graph{GraphID: graphID},
			}
			for _, n := range nodes {
				snap.Nodes = append(snap.Nodes, *n)
			}
			return snap, nil
		},
		claimFn: func(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, n := range nodes {
				if req.Role == model.LeaseRoleExecutor && n.State == model.StateReady && req.Tier == n.EffectiveMinTier {
					n.State = model.StateRunning
					n.LastExecutorID = req.WorkerID
					claimedModels["exec:"+n.NodeID] = req.Model
					claimedWorkers["exec:"+n.NodeID] = req.WorkerID
					return &router.ClaimResponse{
						GraphID: "g-done",
						NodeID:  n.NodeID,
						Attempt: 1,
						Lease: model.Lease{
							LeaseID:      "lease-exec-" + n.NodeID,
							GraphID:      "g-done",
							NodeID:       n.NodeID,
							Role:         model.LeaseRoleExecutor,
							WorkerID:     req.WorkerID,
							FencingToken: 1,
							ClaimedAt:    now,
							ExpiresAt:    now + 60,
						},
						Contract: n.Contract,
					}, nil
				}
				if req.Role == model.LeaseRoleVerifier && n.State == model.StateVerifying {
					if n.LastExecutorID == req.WorkerID {
						continue
					}
					claimedModels["verify:"+n.NodeID] = req.Model
					claimedWorkers["verify:"+n.NodeID] = req.WorkerID
					return &router.ClaimResponse{
						GraphID: "g-done",
						NodeID:  n.NodeID,
						Attempt: 1,
						Lease: model.Lease{
							LeaseID:      "lease-ver-" + n.NodeID,
							GraphID:      "g-done",
							NodeID:       n.NodeID,
							Role:         model.LeaseRoleVerifier,
							WorkerID:     req.WorkerID,
							FencingToken: 2,
							ClaimedAt:    now,
							ExpiresAt:    now + 60,
						},
						Contract: n.Contract,
					}, nil
				}
			}
			return nil, &model.NoWorkError{Message: "no matching node"}
		},
		submitFn: func(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			for _, n := range nodes {
				if req.LeaseID == "lease-exec-"+n.NodeID {
					if n.Contract.Verification.Semantic != nil && n.Contract.Verification.Semantic.Required {
						n.State = model.StateVerifying
					} else {
						n.State = model.StateDone
					}
					return &router.SubmitResponse{GraphID: "g-done", NodeID: n.NodeID, State: n.State, Passed: true}, nil
				}
			}
			return nil, errors.New("unknown lease")
		},
		verifyReportFn: func(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error) {
			mu.Lock()
			defer mu.Unlock()
			n := nodes[nodeID]
			n.State = model.StateDone
			return &router.SubmitResponse{GraphID: "g-done", NodeID: nodeID, State: model.StateDone, Passed: true}, nil
		},
	}

	pool, err := NewPool(api, PoolConfig{
		GraphID:        "g-done",
		Concurrency:    2,
		FastModel:      "fast-model-x",
		StandardModel:  "std-model-y",
		VerifierModel:  "verifier-model-z",
		ApplyOnSuccess: true,
		PollInterval:   20 * time.Millisecond,
		Timeout:        5 * time.Second,
		StagingRoot:    t.TempDir(),
		TierConfig:     config.DefaultConfig(),
		BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
			return &mockBackend{name: runtimeName}, nil
		},
		Prompter: &mockPrompter{},
	})
	if err != nil {
		t.Fatalf("NewPool failed: %v", err)
	}

	summary, err := pool.Run(context.Background())
	if err != nil {
		t.Fatalf("Pool.Run failed: %v", err)
	}
	if summary.Status != PoolStatusDone {
		t.Fatalf("expected status DONE, got %q", summary.Status)
	}
	if summary.DoneNodes != 2 || summary.TotalNodes != 2 {
		t.Fatalf("expected 2/2 done nodes, got %d/%d", summary.DoneNodes, summary.TotalNodes)
	}
	if summary.AppliedBranch != "dag-out/g-done" || !api.gitApplyCalled.Load() {
		t.Fatalf("expected GitApply to be called on success, got branch=%q", summary.AppliedBranch)
	}

	mu.Lock()
	defer mu.Unlock()
	if claimedModels["exec:n-fast"] != "fast-model-x" {
		t.Fatalf("expected fast node to use fast-model-x, got %q", claimedModels["exec:n-fast"])
	}
	if claimedModels["exec:n-verify"] != "std-model-y" {
		t.Fatalf("expected standard node to use std-model-y, got %q", claimedModels["exec:n-verify"])
	}
	if claimedModels["verify:n-verify"] != "verifier-model-z" {
		t.Fatalf("expected verifier to use verifier-model-z, got %q", claimedModels["verify:n-verify"])
	}
	if claimedWorkers["exec:n-verify"] == claimedWorkers["verify:n-verify"] {
		t.Fatalf("expected distinct worker_id for executor vs verifier, both were %q", claimedWorkers["exec:n-verify"])
	}
}

func TestPoolRunExitsPromptlyOnStalled(t *testing.T) {
	cases := []struct {
		name           string
		nodes          []model.Node
		wantFailedLen  int
		wantBlockedLen int
	}{
		{
			name: "needs_replan",
			nodes: []model.Node{
				{GraphID: "g-stall", NodeID: "n1", State: model.StateDone},
				{GraphID: "g-stall", NodeID: "n2", State: model.StateNeedsReplan},
				{GraphID: "g-stall", NodeID: "n3", State: model.StateBlocked},
			},
			wantFailedLen:  1,
			wantBlockedLen: 1,
		},
		{
			name: "awaiting_human",
			nodes: []model.Node{
				{GraphID: "g-stall", NodeID: "n1", State: model.StateDone},
				{GraphID: "g-stall", NodeID: "n2", State: model.StateAwaitingHuman},
			},
			wantFailedLen:  0,
			wantBlockedLen: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := &mockAPI{
				getGraphFn: func(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
					return &model.GraphSnapshot{
						Graph: model.Graph{GraphID: graphID},
						Nodes: tc.nodes,
					}, nil
				},
			}

			pool, err := NewPool(api, PoolConfig{
				GraphID:      "g-stall",
				Concurrency:  2,
				PollInterval: 20 * time.Millisecond,
				Timeout:      5 * time.Second,
				StagingRoot:  t.TempDir(),
				BackendFactory: func(runtimeName, cmdTemplate string) (Backend, error) {
					return &mockBackend{}, nil
				},
				Prompter: &mockPrompter{},
			})
			if err != nil {
				t.Fatalf("NewPool failed: %v", err)
			}

			start := time.Now()
			summary, err := pool.Run(context.Background())
			if err == nil {
				t.Fatalf("expected informative error on STALLED graph, got nil")
			}
			if time.Since(start) > 1*time.Second {
				t.Fatalf("expected prompt exit on STALLED, took %v", time.Since(start))
			}
			if summary == nil || summary.Status != PoolStatusStalled {
				t.Fatalf("expected status STALLED, got %+v", summary)
			}
			if len(summary.FailedNodes) != tc.wantFailedLen {
				t.Fatalf("expected %d failed nodes, got %v", tc.wantFailedLen, summary.FailedNodes)
			}
			if len(summary.BlockedNodes) != tc.wantBlockedLen {
				t.Fatalf("expected %d blocked nodes, got %v", tc.wantBlockedLen, summary.BlockedNodes)
			}
		})
	}
}
