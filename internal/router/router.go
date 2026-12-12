package router

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
)

// Router manages worker registration, atomic capability-based lease claiming, heartbeats,
// submission/verification, three-class failure escalation, and lease expiration reaping.
type Router struct {
	Engine       *engine.Engine
	Store        store.Store
	BlobStore    *artifacts.Store
	GitWS        *gitws.Manager
	Verifier     *verify.Runner
	DataDir      string
	DefaultTTL   time.Duration
	TierGraceSec int64
	ShadowRates  model.TierShadowRates
}

func New(eng *engine.Engine) *Router {
	return &Router{
		Engine:       eng,
		Store:        eng.Store,
		BlobStore:    eng.BlobStore,
		GitWS:        eng.GitWS,
		Verifier:     eng.Verifier,
		DataDir:      eng.DataDir,
		DefaultTTL:   60 * time.Second,
		TierGraceSec: 5,
		ShadowRates:  model.DefaultTierShadowRates(),
	}
}

func (r *Router) shadowCostForTier(tier model.Tier) float64 {
	return r.ShadowRates.RateForTier(tier)
}

// ClaimRequest is sent by CLI, SDK, or MCP workers to claim a node lease.
type ClaimRequest struct {
	GraphID      string          `json:"graph_id,omitempty"`
	Role         model.LeaseRole `json:"role,omitempty"` // executor | verifier
	WorkerID     string          `json:"worker_id,omitempty"`
	Runtime      string          `json:"runtime,omitempty"`
	Model        string          `json:"model,omitempty"`
	Tier         model.Tier      `json:"tier,omitempty"`
	Capabilities []string        `json:"capabilities,omitempty"`
	CostInMTok   float64         `json:"cost_in_mtok,omitempty"`
	CostOutMTok  float64         `json:"cost_out_mtok,omitempty"`
	MaxConc      int             `json:"max_conc,omitempty"`
	TTLSec       int             `json:"ttl_sec,omitempty"`
	NodeID       string          `json:"node_id,omitempty"` // optional explicit node pin
}

// ClaimResponse gives the worker strictly its contract, declared input artifacts, workspace, and retry context.
type ClaimResponse struct {
	Lease             model.Lease               `json:"lease"`
	GraphID           string                    `json:"graph_id"`
	NodeID            string                    `json:"node_id"`
	Attempt           int                       `json:"attempt"`
	Contract          model.Contract            `json:"contract"`
	WorkspaceDir      string                    `json:"workspace_dir,omitempty"`
	InputArtifacts    map[string]model.Artifact `json:"input_artifacts,omitempty"`
	PreviousArtifacts []model.Artifact          `json:"previous_artifacts,omitempty"`
	HintArtifacts     []model.HintArtifact      `json:"hint_artifacts,omitempty"`
	LastError         *model.FailureReport      `json:"last_error,omitempty"`
	// For verifier role: outputs submitted by executor + git diff patch if code node
	CandidateArtifacts []model.Artifact `json:"candidate_artifacts,omitempty"`
	DiffPatch          string           `json:"diff_patch,omitempty"`
}

// SubmitArtifactSpec describes one artifact submitted with a lease completion.
type SubmitArtifactSpec struct {
	Name         string             `json:"name"`
	Type         model.ArtifactType `json:"type,omitempty"`
	ArtifactHash string             `json:"artifact_hash,omitempty"` // if already uploaded via POST /v1/artifacts
	Content      []byte             `json:"content,omitempty"`       // inline bytes (or base64 via JSON)
	Text         string             `json:"text,omitempty"`          // convenience UTF-8 text/JSON payload
	Meta         map[string]any     `json:"meta,omitempty"`
}

// SubmitRequest completes an executor lease.
type SubmitRequest struct {
	LeaseID                 string               `json:"lease_id"`
	FencingToken            int64                `json:"fencing_token"`
	CommitWorktree          bool                 `json:"commit_worktree,omitempty"`
	CommitMessage           string               `json:"commit_message,omitempty"`
	Artifacts               []SubmitArtifactSpec `json:"artifacts,omitempty"`
	InputTokens             int64                `json:"input_tokens,omitempty"`
	OutputTokens            int64                `json:"output_tokens,omitempty"`
	CostUSD                 float64              `json:"cost_usd,omitempty"`
	AgentOutput             string               `json:"agent_output,omitempty"`
	AgentOutputArtifactHash string               `json:"agent_output_artifact_hash,omitempty"`
	AgentOutputSummary      string               `json:"agent_output_summary,omitempty"`
}

// SubmitResponse describes the outcome of deterministic verification and resulting node state.
type SubmitResponse struct {
	GraphID     string             `json:"graph_id"`
	NodeID      string             `json:"node_id"`
	State       model.NodeState    `json:"state"`
	Passed      bool               `json:"passed"`
	GateResults []model.GateResult `json:"gate_results,omitempty"`
	Artifacts   []model.Artifact   `json:"artifacts,omitempty"`
	Escalated   bool               `json:"escalated,omitempty"`
	NewMinTier  model.Tier         `json:"new_min_tier,omitempty"`
}

// VerifyReportRequest completes a verifier lease.
type VerifyReportRequest struct {
	LeaseID                 string             `json:"lease_id"`
	FencingToken            int64              `json:"fencing_token"`
	Report                  model.VerifyReport `json:"report"`
	CostUSD                 float64            `json:"cost_usd,omitempty"`
	AgentOutput             string             `json:"agent_output,omitempty"`
	AgentOutputArtifactHash string             `json:"agent_output_artifact_hash,omitempty"`
	AgentOutputSummary      string             `json:"agent_output_summary,omitempty"`
}

// FailRequest reports an explicit worker failure.
type FailRequest struct {
	LeaseID      string             `json:"lease_id"`
	FencingToken int64              `json:"fencing_token"`
	Class        model.FailureClass `json:"class,omitempty"`
	Reason       string             `json:"reason,omitempty"`
	Detail       string             `json:"detail,omitempty"`
}

// RegisterWorker upserts a worker heartbeat/capability record.
func (r *Router) RegisterWorker(ctx context.Context, w model.Worker) (*model.Worker, error) {
	if w.WorkerID == "" {
		w.WorkerID = "w-" + uuid.NewString()[:8]
	}
	if w.Runtime == "" {
		w.Runtime = "sdk"
	}
	if w.Tier == "" {
		w.Tier = model.TierStandard
	}
	if !w.Tier.Valid() {
		return nil, model.NewValidationError("invalid worker tier %q", w.Tier)
	}
	if w.MaxConc <= 0 {
		w.MaxConc = 1
	}
	w.LastSeenAt = time.Now().Unix()

	err := r.Store.WithTx(ctx, func(tx store.Tx) error {
		return tx.UpsertWorker(ctx, w)
	})
	if err != nil {
		return nil, err
	}
	return &w, nil
}

// ListWorkers returns all registered workers.
func (r *Router) ListWorkers(ctx context.Context) ([]model.Worker, error) {
	var out []model.Worker
	err := r.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		out, err = tx.ListWorkers(ctx)
		return err
	})
	return out, err
}

// Claim atomically selects the highest-scoring eligible node for the requesting worker and issues a fenced lease.
func (r *Router) Claim(ctx context.Context, req ClaimRequest) (*ClaimResponse, error) {
	if req.Role == "" {
		req.Role = model.LeaseRoleExecutor
	}
	if req.Role != model.LeaseRoleExecutor && req.Role != model.LeaseRoleVerifier {
		return nil, model.NewValidationError("invalid claim role %q", req.Role)
	}
	if req.WorkerID == "" {
		req.WorkerID = "w-" + uuid.NewString()[:8]
	}
	if req.Runtime == "" {
		req.Runtime = "cli"
	}
	if req.Tier == "" {
		req.Tier = model.TierStandard
	}
	if !req.Tier.Valid() {
		return nil, model.NewValidationError("invalid tier %q", req.Tier)
	}
	if req.MaxConc <= 0 {
		req.MaxConc = 1
	}
	ttl := r.DefaultTTL
	if req.TTLSec > 0 {
		ttl = time.Duration(req.TTLSec) * time.Second
	}

	now := time.Now().Unix()
	worker := model.Worker{
		WorkerID:     req.WorkerID,
		Runtime:      req.Runtime,
		Model:        req.Model,
		Tier:         req.Tier,
		Capabilities: req.Capabilities,
		CostInMTok:   req.CostInMTok,
		CostOutMTok:  req.CostOutMTok,
		MaxConc:      req.MaxConc,
		LastSeenAt:   now,
	}

	var claimedResp *ClaimResponse
	var emitted []model.Event
	var needWorktree bool
	var worktreeGraph model.Graph
	var worktreeNode model.Node
	var worktreeLease model.Lease
	var worktreeParents []string

	err := r.Store.WithTx(ctx, func(tx store.Tx) error {
		if err := tx.UpsertWorker(ctx, worker); err != nil {
			return err
		}

		// Determine candidate graphs
		var graphs []model.Graph
		if req.GraphID != "" {
			g, err := tx.GetGraph(ctx, req.GraphID)
			if err != nil {
				return err
			}
			graphs = []model.Graph{*g}
		} else {
			var err error
			graphs, err = tx.ListGraphs(ctx)
			if err != nil {
				return err
			}
		}

		allWorkers, err := tx.ListWorkers(ctx)
		if err != nil {
			return err
		}

		type candidate struct {
			graph model.Graph
			node  model.Node
			edges []model.Edge
			score float64
		}
		var candidates []candidate

		for _, g := range graphs {
			if g.Paused {
				continue
			}
			if g.BudgetUSD != nil && g.SpentUSD >= *g.BudgetUSD {
				continue
			}
			nodes, err := tx.ListNodes(ctx, g.GraphID)
			if err != nil {
				return err
			}
			edges, err := tx.ListEdges(ctx, g.GraphID)
			if err != nil {
				return err
			}
			activeLeases, err := tx.ListActiveLeases(ctx, g.GraphID)
			if err != nil {
				return err
			}

			activeLeaseByNode := make(map[string]model.Lease)
			activeCountByWorker := make(map[string]int)
			for _, l := range activeLeases {
				activeLeaseByNode[l.NodeID] = l
				activeCountByWorker[l.WorkerID]++
			}
			if activeCountByWorker[worker.WorkerID] >= worker.MaxConc {
				continue
			}

			nodeMap := make(map[string]model.Node, len(nodes))
			maxCP := 1.0
			minPrio, maxPrio := math.MaxInt, math.MinInt
			maxWait := int64(1)
			for _, n := range nodes {
				nodeMap[n.NodeID] = n
				if n.CriticalPathWeight > maxCP {
					maxCP = n.CriticalPathWeight
				}
				if n.Priority < minPrio {
					minPrio = n.Priority
				}
				if n.Priority > maxPrio {
					maxPrio = n.Priority
				}
				if n.ReadySince > 0 && now-n.ReadySince > maxWait {
					maxWait = now - n.ReadySince
				}
			}

			parentsOf := make(map[string][]string)
			for _, ed := range edges {
				parentsOf[ed.ToNode] = append(parentsOf[ed.ToNode], ed.FromNode)
			}

			for _, n := range nodes {
				if req.NodeID != "" && n.NodeID != req.NodeID {
					continue
				}
				if n.Paused {
					continue
				}
				if _, hasLease := activeLeaseByNode[n.NodeID]; hasLease {
					continue
				}
				if n.Contract.Execution.BudgetUSD != nil && n.SpentUSD >= *n.Contract.Execution.BudgetUSD {
					continue
				}

				var reqCaps []string
				var reqTier model.Tier

				if req.Role == model.LeaseRoleExecutor {
					if n.State != model.StateReady {
						continue
					}
					// Skip gate nodes (handled automatically by engine) and clean merge nodes that haven't fallen back yet
					if n.Kind == model.NodeKindGate {
						continue
					}
					if n.Kind == model.NodeKindMerge && n.LastError == nil {
						continue
					}
					reqCaps = n.Contract.Execution.RequiredCapabilities
					reqTier = n.EffectiveMinTier
				} else {
					// Verifier role
					if n.State != model.StateVerifying {
						continue
					}
					sem := n.Contract.Verification.Semantic
					if sem == nil || !sem.Required {
						continue
					}
					if sem.ForbidSameWorker && n.LastExecutorID != "" && n.LastExecutorID == worker.WorkerID {
						continue
					}
					// Cross-model 10s grace window if a different eligible model was seen within 60s
					if sem.PreferDifferentModel && n.LastExecutorModel != "" && worker.Model == n.LastExecutorModel {
						if now-n.ReadySince < 10 && hasOtherEligibleModel(allWorkers, worker, sem.VerifierCapabilities, sem.MinTier, n.LastExecutorID, now) {
							continue
						}
					}
					reqCaps = sem.VerifierCapabilities
					reqTier = sem.MinTier
				}

				if !hasAllCaps(worker.Capabilities, reqCaps) {
					continue
				}
				if worker.Tier.Rank() < reqTier.Rank() {
					continue
				}

				// Anti-Waste Tier Guard: frontier worker waits tier_grace_ms for idle fast worker
				if req.Role == model.LeaseRoleExecutor && worker.Tier == model.TierFrontier && reqTier == model.TierFast {
					if now-n.ReadySince < r.TierGraceSec && hasIdleLowerTierWorker(allWorkers, activeCountByWorker, reqCaps, now) {
						continue
					}
				}

				// Scoring formula from Section 5.2
				normCP := n.CriticalPathWeight / maxCP
				normPrio := 0.5
				if maxPrio > minPrio {
					normPrio = float64(n.Priority-minPrio) / float64(maxPrio-minPrio)
				}
				tFit := tierFit(worker.Tier, reqTier)
				aff := 0.0
				for _, pid := range parentsOf[n.NodeID] {
					if pn, ok := nodeMap[pid]; ok && pn.LastExecutorID == worker.WorkerID {
						aff = 1.0
						break
					}
				}
				waitAge := 0.0
				if n.ReadySince > 0 {
					waitAge = float64(now-n.ReadySince) / float64(maxWait)
				}
				score := 0.45*normCP + 0.20*normPrio + 0.20*tFit + 0.10*aff + 0.05*waitAge
				// Escalation bonus: prefer different model family on Attempt >= 2
				if req.Role == model.LeaseRoleExecutor && n.Attempt >= 2 && n.LastExecutorModel != "" && worker.Model != "" && worker.Model != n.LastExecutorModel {
					score += 0.05
				}

				candidates = append(candidates, candidate{
					graph: g,
					node:  n,
					edges: edges,
					score: score,
				})
			}
		}

		if len(candidates) == 0 {
			return &model.NoWorkError{Message: "no matching work available"}
		}

		sort.Slice(candidates, func(i, j int) bool {
			if candidates[i].score != candidates[j].score {
				return candidates[i].score > candidates[j].score
			}
			return candidates[i].node.NodeID < candidates[j].node.NodeID
		})

		chosen := candidates[0]
		n := chosen.node
		g := chosen.graph

		// Advance fencing token & state
		n.FencingToken++
		if req.Role == model.LeaseRoleExecutor {
			n.Attempt++
			n.State = model.StateRunning
		}

		lease := model.Lease{
			LeaseID:      "lease-" + uuid.NewString()[:12],
			GraphID:      g.GraphID,
			NodeID:       n.NodeID,
			Role:         req.Role,
			WorkerID:     worker.WorkerID,
			FencingToken: n.FencingToken,
			ClaimedAt:    now,
			HeartbeatAt:  now,
			ExpiresAt:    now + int64(ttl.Seconds()),
			Status:       model.LeaseStatusActive,
		}

		// Collect declared input artifacts only (never upstream chat transcripts)
		inputArts := make(map[string]model.Artifact)
		for _, ed := range chosen.edges {
			if ed.ToNode == n.NodeID && ed.EdgeKind == model.EdgeKindData {
				art, err := tx.GetLatestArtifact(ctx, g.GraphID, ed.FromNode, ed.FromArtifact)
				if err != nil {
					return err
				}
				if art != nil {
					inputArts[ed.ToInput] = *art
				}
			}
		}

		prevArts, err := tx.ListNodeArtifacts(ctx, g.GraphID, n.NodeID)
		if err != nil {
			return err
		}

		var candidateArts []model.Artifact
		if req.Role == model.LeaseRoleVerifier {
			for _, a := range prevArts {
				if a.Attempt == n.Attempt {
					candidateArts = append(candidateArts, a)
				}
			}
		}

		// Check if we need a git worktree provisioned outside the SQLite lock
		if req.Role == model.LeaseRoleExecutor && g.RepoRoot != "" && r.GitWS != nil &&
			((n.Kind == model.NodeKindCode && (n.Contract.CodeWorkspace == nil || n.Contract.CodeWorkspace.Mode == "worktree")) || n.Kind == model.NodeKindMerge) {
			needWorktree = true
			worktreeGraph = g
			worktreeNode = n
			worktreeLease = lease
			worktreeParents, err = engine.CollectParentCommitsTx(ctx, tx, g.GraphID, n.NodeID, chosen.edges)
			if err != nil {
				return err
			}
		}

		if err := tx.UpsertNode(ctx, n); err != nil {
			return err
		}
		if err := tx.CreateLease(ctx, lease); err != nil {
			return err
		}
		ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "LeaseClaimed", worker.WorkerID, map[string]any{
			"lease_id":      lease.LeaseID,
			"node_id":       n.NodeID,
			"role":          lease.Role,
			"worker_id":     worker.WorkerID,
			"model":         worker.Model,
			"tier":          worker.Tier,
			"attempt":       n.Attempt,
			"fencing_token": lease.FencingToken,
		})
		if err != nil {
			return err
		}
		emitted = append(emitted, ev)

		claimedResp = &ClaimResponse{
			Lease:              lease,
			GraphID:            g.GraphID,
			NodeID:             n.NodeID,
			Attempt:            n.Attempt,
			Contract:           n.Contract,
			InputArtifacts:     inputArts,
			PreviousArtifacts:  prevArts,
			HintArtifacts:      n.Contract.HintArtifacts,
			LastError:          n.LastError,
			CandidateArtifacts: candidateArts,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Provision git worktree outside SQLite lock if required
	if needWorktree {
		wtPath, branchName, baseSHA, conflictErr := r.provisionWorktree(ctx, worktreeGraph, worktreeNode, worktreeParents)
		if conflictErr != nil {
			// Roll back lease & mark node NEEDS_REPLAN on unexpected multi-parent conflict before spending tokens
			var revokeEv []model.Event
			_ = r.Store.WithTx(ctx, func(tx store.Tx) error {
				l, err := tx.GetLease(ctx, worktreeLease.LeaseID)
				if err == nil {
					l.Status = model.LeaseStatusRevoked
					_ = tx.UpdateLease(ctx, *l)
				}
				n, err := tx.GetNode(ctx, worktreeGraph.GraphID, worktreeNode.NodeID)
				if err == nil {
					n.FencingToken++
					n.State = model.StateNeedsReplan
					n.LastError = &model.FailureReport{
						Class:         model.FailureBlockedBySpec,
						Reason:        "multi_parent_merge_conflict",
						Detail:        conflictErr.Error(),
						ConflictFiles: conflictErr.Files,
						Timestamp:     time.Now().Unix(),
					}
					_ = tx.UpsertNode(ctx, *n)
				}
				ev, err := appendRouterEvent(ctx, tx, worktreeGraph.GraphID, worktreeGraph.Version, "MergeConflictDetected", "router", map[string]any{
					"node_id":        worktreeNode.NodeID,
					"conflict_files": conflictErr.Files,
					"detail":         conflictErr.Error(),
				})
				if err == nil {
					revokeEv = append(revokeEv, ev)
				}
				return nil
			})
			r.Engine.EmitEvents(revokeEv)
			return nil, conflictErr
		}

		// Save worktree metadata onto the active lease
		_ = r.Store.WithTx(ctx, func(tx store.Tx) error {
			l, err := tx.GetLease(ctx, worktreeLease.LeaseID)
			if err != nil {
				return err
			}
			l.WorktreePath = wtPath
			l.BranchName = branchName
			l.BaseCommit = baseSHA
			return tx.UpdateLease(ctx, *l)
		})
		claimedResp.Lease.WorktreePath = wtPath
		claimedResp.Lease.BranchName = branchName
		claimedResp.Lease.BaseCommit = baseSHA
		claimedResp.WorkspaceDir = wtPath
	}

	// For verifier role on code nodes, attach unified git diff patch for review convenience
	if req.Role == model.LeaseRoleVerifier && r.GitWS != nil {
		var g *model.Graph
		_ = r.Store.WithRead(ctx, func(tx store.ReadTx) error {
			var err error
			g, err = tx.GetGraph(ctx, claimedResp.GraphID)
			return err
		})
		if g != nil && g.RepoRoot != "" {
			for _, a := range claimedResp.CandidateArtifacts {
				if a.ArtifactType == model.ArtifactTypeGitTree && a.GitBaseSHA() != "" && a.GitCommitSHA() != "" {
					if diff, err := r.GitWS.DiffPatch(ctx, g.RepoRoot, a.GitBaseSHA(), a.GitCommitSHA()); err == nil {
						claimedResp.DiffPatch = diff
					}
					break
				}
			}
		}
	}

	r.Engine.EmitEvents(emitted)
	return claimedResp, nil
}

type mergeConflictError struct {
	Files  []string
	Output string
}

func (e *mergeConflictError) Error() string {
	return fmt.Sprintf("merge conflict in files %v: %s", e.Files, e.Output)
}

func (r *Router) provisionWorktree(ctx context.Context, g model.Graph, n model.Node, parentCommits []string) (wtPath, branchName, baseSHA string, cErr *mergeConflictError) {
	// If merge node is in conflict fallback mode, create a conflict worktree pre-loaded with conflict markers
	if n.Kind == model.NodeKindMerge && n.LastError != nil && n.LastError.Reason == "merge_conflict" && len(parentCommits) >= 2 {
		wt, br, err := r.GitWS.CreateConflictWorktree(ctx, g.RepoRoot, r.DataDir, g.GraphID, n.NodeID, n.Attempt, parentCommits)
		if err != nil {
			return "", "", "", &mergeConflictError{Output: err.Error()}
		}
		return wt, br, g.BaseCommit, nil
	}

	baseRes, err := r.GitWS.ComputeBaseCommit(ctx, g.RepoRoot, g.GraphID, n.NodeID, g.BaseCommit, parentCommits)
	if err != nil {
		return "", "", "", &mergeConflictError{Output: err.Error()}
	}
	if !baseRes.Clean {
		return "", "", "", &mergeConflictError{Files: baseRes.ConflictFiles, Output: baseRes.ConflictOutput}
	}
	wt, br, err := r.GitWS.CreateWorktree(ctx, g.RepoRoot, r.DataDir, g.GraphID, n.NodeID, n.Attempt, baseRes.CommitSHA)
	if err != nil {
		return "", "", "", &mergeConflictError{Output: err.Error()}
	}
	return wt, br, baseRes.CommitSHA, nil
}

// Heartbeat extends an active lease TTL after verifying the fencing token.
func (r *Router) Heartbeat(ctx context.Context, leaseID string, fencingToken int64, extendSec int) (*model.Lease, error) {
	ttl := r.DefaultTTL
	if extendSec > 0 {
		ttl = time.Duration(extendSec) * time.Second
	}
	now := time.Now().Unix()
	var updated model.Lease

	err := r.Store.WithTx(ctx, func(tx store.Tx) error {
		l, err := tx.GetLease(ctx, leaseID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
		if err != nil {
			return err
		}
		if l.Status != model.LeaseStatusActive || l.FencingToken != fencingToken || n.FencingToken != fencingToken {
			return &model.LeaseRevokedError{
				LeaseID: leaseID,
				Message: fmt.Sprintf("lease %q revoked or fencing token mismatch", leaseID),
			}
		}
		l.HeartbeatAt = now
		l.ExpiresAt = now + int64(ttl.Seconds())
		if err := tx.UpdateLease(ctx, *l); err != nil {
			return err
		}
		if w, err := tx.GetWorker(ctx, l.WorkerID); err == nil {
			w.LastSeenAt = now
			_ = tx.UpsertWorker(ctx, *w)
		}
		updated = *l
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &updated, nil
}

// Submit verifies fencing token, stores artifacts / commits worktree, executes deterministic gates,
// and transitions the node (or escalates on gate failure).
func (r *Router) Submit(ctx context.Context, req SubmitRequest) (*SubmitResponse, error) {
	// Step 1: Validate lease & fencing token in read tx before doing disk/git work
	var lease model.Lease
	var node model.Node
	var graph model.Graph
	var worker *model.Worker

	err := r.Store.WithRead(ctx, func(tx store.ReadTx) error {
		l, err := tx.GetLease(ctx, req.LeaseID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
		if err != nil {
			return err
		}
		if l.Status != model.LeaseStatusActive || l.FencingToken != req.FencingToken || n.FencingToken != req.FencingToken {
			return &model.LeaseRevokedError{
				LeaseID: req.LeaseID,
				Message: fmt.Sprintf("lease %q revoked or fencing token mismatch", req.LeaseID),
			}
		}
		if l.Role != model.LeaseRoleExecutor {
			return model.NewValidationError("lease %q is a verifier lease; use verify-report instead of submit", req.LeaseID)
		}
		g, err := tx.GetGraph(ctx, l.GraphID)
		if err != nil {
			return err
		}
		w, _ := tx.GetWorker(ctx, l.WorkerID)
		lease = *l
		node = *n
		graph = *g
		worker = w
		return nil
	})
	if err != nil {
		return nil, err
	}

	now := time.Now().Unix()
	artMap := make(map[string]model.Artifact)
	var changedFiles []string
	var gitCommit *gitws.CommitResult

	// Step 2: Commit worktree if requested or if node is code/merge with a worktree
	if (req.CommitWorktree || node.Kind == model.NodeKindCode || node.Kind == model.NodeKindMerge) &&
		lease.WorktreePath != "" && graph.RepoRoot != "" && r.GitWS != nil {
		commitRes, err := r.GitWS.CommitWorktree(ctx, graph.RepoRoot, lease.WorktreePath, graph.GraphID, node.NodeID, node.Attempt, lease.BaseCommit, req.CommitMessage)
		if err != nil {
			return nil, fmt.Errorf("commit worktree: %w", err)
		}
		gitCommit = commitRes
		changedFiles = commitRes.ChangedFiles

		// Bind to declared git_tree output (or default "impl_tree")
		outName := "impl_tree"
		for _, ospec := range node.Contract.Outputs {
			if ospec.Type == model.ArtifactTypeGitTree {
				outName = ospec.Name
				break
			}
		}
		artMap[outName] = model.Artifact{
			ArtifactID:   commitRes.TreeSHA,
			GraphID:      graph.GraphID,
			NodeID:       node.NodeID,
			Attempt:      node.Attempt,
			Name:         outName,
			ArtifactType: model.ArtifactTypeGitTree,
			StorageURI:   "git://" + commitRes.RefName,
			Meta: map[string]any{
				"commit_sha":    commitRes.CommitSHA,
				"tree_sha":      commitRes.TreeSHA,
				"base_sha":      commitRes.BaseSHA,
				"changed_files": commitRes.ChangedFiles,
			},
			CreatedAt: now,
		}
	}

	// Step 3: Store explicit submitted artifacts in content-addressed BlobStore
	for _, spec := range req.Artifacts {
		if spec.Name == "" {
			return nil, model.NewValidationError("submitted artifact missing name")
		}
		aType := spec.Type
		if aType == "" {
			if ospec, ok := node.Contract.OutputByName(spec.Name); ok && ospec.Type != "" {
				aType = ospec.Type
			} else {
				aType = model.ArtifactTypeFile
			}
		}
		meta := make(map[string]any)
		for k, v := range spec.Meta {
			meta[k] = v
		}

		var hash, uri string
		if spec.ArtifactHash != "" {
			hash = spec.ArtifactHash
			p, err := r.BlobStore.BlobPath(hash)
			if err != nil {
				return nil, model.NewValidationError("invalid artifact_hash: %v", err)
			}
			uri = "file://" + p
		} else {
			data := spec.Content
			if len(data) == 0 && spec.Text != "" {
				data = []byte(spec.Text)
			}
			var size int64
			var err error
			hash, uri, size, err = r.BlobStore.PutBytes(data)
			if err != nil {
				return nil, fmt.Errorf("store artifact %q: %w", spec.Name, err)
			}
			meta["size"] = size
		}

		artMap[spec.Name] = model.Artifact{
			ArtifactID:   hash,
			GraphID:      graph.GraphID,
			NodeID:       node.NodeID,
			Attempt:      node.Attempt,
			Name:         spec.Name,
			ArtifactType: aType,
			StorageURI:   uri,
			Meta:         meta,
			CreatedAt:    now,
		}
	}

	// Step 3b: Store optional full agent output / transcript in content-addressed BlobStore
	// Strictly isolated in node_outputs for operator observability—never forwarded to downstream ClaimResponse.InputArtifacts.
	agentOutHash, agentOutSize, agentOutSummary, hasAgentOut, err := r.resolveAgentOutputBlob(req.AgentOutput, req.AgentOutputArtifactHash, req.AgentOutputSummary)
	if err != nil {
		return nil, err
	}

	// Step 4: Execute deterministic verification gates outside DB write lock
	workDir := lease.WorktreePath
	if workDir == "" {
		workDir = graph.RepoRoot
	}
	gateRes := r.Verifier.Run(ctx, verify.RunInput{
		Contract:     node.Contract,
		WorkDir:      workDir,
		ChangedFiles: changedFiles,
		Artifacts:    artMap,
		BlobStore:    r.BlobStore,
	})

	// Calculate actual cost (if self-reported or derivable from worker API rates)
	// and equivalent shadow cost (for subscription-based workers reporting cost_usd=0).
	costUSD := req.CostUSD
	if costUSD == 0 && worker != nil && (req.InputTokens > 0 || req.OutputTokens > 0) {
		costUSD = (float64(req.InputTokens)/1_000_000.0)*worker.CostInMTok + (float64(req.OutputTokens)/1_000_000.0)*worker.CostOutMTok
	}
	shadowTier := node.EffectiveMinTier
	if worker != nil && worker.Tier.Valid() {
		shadowTier = worker.Tier
	}
	shadowUSD := costUSD
	if shadowUSD == 0 {
		shadowUSD = r.shadowCostForTier(shadowTier)
	}
	elapsedSec := now - lease.ClaimedAt
	if elapsedSec < 1 {
		elapsedSec = 1
	}

	// Step 5: Atomically re-verify fencing token, persist artifacts, update node & graph state
	var resp SubmitResponse
	var emitted []model.Event
	var shouldCleanupWorktree bool
	var shouldReconcile bool
	var updateOutputCommit string

	err = r.Store.WithTx(ctx, func(tx store.Tx) error {
		l, err := tx.GetLease(ctx, req.LeaseID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
		if err != nil {
			return err
		}
		// Re-check fencing token inside write tx (prevents late/zombie commits!)
		if l.Status != model.LeaseStatusActive || l.FencingToken != req.FencingToken || n.FencingToken != req.FencingToken {
			return &model.LeaseRevokedError{
				LeaseID: req.LeaseID,
				Message: fmt.Sprintf("lease %q was revoked while submitting", req.LeaseID),
			}
		}
		g, err := tx.GetGraph(ctx, l.GraphID)
		if err != nil {
			return err
		}
		edges, err := tx.ListEdges(ctx, g.GraphID)
		if err != nil {
			return err
		}

		// Track if output hashes changed vs previous attempt (for downstream STALE check)
		outputHashChanged := false
		var savedArts []model.Artifact
		for _, a := range artMap {
			prev, _ := tx.GetLatestArtifact(ctx, g.GraphID, n.NodeID, a.Name)
			if prev == nil || prev.ArtifactID != a.ArtifactID {
				outputHashChanged = true
			}
			if err := tx.UpsertArtifact(ctx, a); err != nil {
				return err
			}
			savedArts = append(savedArts, a)
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "ArtifactStored", l.WorkerID, map[string]any{
				"node_id":       n.NodeID,
				"name":          a.Name,
				"artifact_id":   a.ArtifactID,
				"artifact_type": a.ArtifactType,
				"attempt":       a.Attempt,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		if hasAgentOut {
			outRec := model.NodeOutput{
				GraphID:    g.GraphID,
				NodeID:     n.NodeID,
				Attempt:    n.Attempt,
				Role:       model.LeaseRoleExecutor,
				WorkerID:   l.WorkerID,
				ArtifactID: agentOutHash,
				ByteSize:   agentOutSize,
				Summary:    agentOutSummary,
				CreatedAt:  now,
			}
			if err := tx.UpsertNodeOutput(ctx, outRec); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeOutputAttached", l.WorkerID, map[string]any{
				"node_id":     n.NodeID,
				"attempt":     n.Attempt,
				"role":        outRec.Role,
				"worker_id":   l.WorkerID,
				"artifact_id": outRec.ArtifactID,
				"byte_size":   outRec.ByteSize,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		l.Status = model.LeaseStatusCompleted
		if err := tx.UpdateLease(ctx, *l); err != nil {
			return err
		}

		n.LastExecutorID = l.WorkerID
		if worker != nil {
			n.LastExecutorModel = worker.Model
		}
		n.SpentUSD += costUSD
		n.ShadowSpentUSD += shadowUSD
		n.ComputeSec += elapsedSec
		n.InputTokens += req.InputTokens
		n.OutputTokens += req.OutputTokens
		g.SpentUSD += costUSD
		g.ShadowSpentUSD += shadowUSD
		g.ComputeSec += elapsedSec
		g.InputTokens += req.InputTokens
		g.OutputTokens += req.OutputTokens
		g.UpdatedAt = now
		if err := tx.UpdateGraph(ctx, *g); err != nil {
			return err
		}

		escalated := false
		if !gateRes.Passed {
			report := &model.FailureReport{
				Class:       model.FailureGateFailed,
				Reason:      "deterministic_gate_failed",
				GateResults: gateRes.Results,
				Timestamp:   now,
			}
			evs, esc, err := applyGateFailureTx(ctx, tx, g, n, report, l.WorkerID, now)
			if err != nil {
				return err
			}
			escalated = esc
			emitted = append(emitted, evs...)
		} else {
			n.LastError = nil
			wasDraining := n.Draining
			n.Draining = false

			sem := n.Contract.Verification.Semantic
			if sem != nil && sem.Required {
				n.State = model.StateVerifying
				n.ReadySince = now
				if err := tx.UpsertNode(ctx, *n); err != nil {
					return err
				}
				ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeVerifying", l.WorkerID, map[string]any{
					"node_id": n.NodeID, "attempt": n.Attempt, "gate_results": gateRes.Results,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
			} else if n.Contract.Verification.HumanGate != nil && n.Contract.Verification.HumanGate.Required {
				n.State = model.StateAwaitingHuman
				if err := tx.UpsertNode(ctx, *n); err != nil {
					return err
				}
				ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeAwaitingHuman", l.WorkerID, map[string]any{
					"node_id": n.NodeID, "attempt": n.Attempt,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)
			} else {
				digest, err := engine.ComputeInputDigestTx(ctx, tx, n, edges)
				if err != nil {
					return err
				}
				n.State = model.StateDone
				n.LastVerifiedInHash = digest
				if err := tx.UpsertNode(ctx, *n); err != nil {
					return err
				}
				if wasDraining {
					// If node was draining during an upstream mutation, check if inputs still match; ReconcileGraph will handle
					shouldReconcile = true
				}
				ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeCompleted", l.WorkerID, map[string]any{
					"node_id":      n.NodeID,
					"attempt":      n.Attempt,
					"input_digest": digest,
					"gate_results": gateRes.Results,
				})
				if err != nil {
					return err
				}
				emitted = append(emitted, ev)

				if outputHashChanged {
					stEvs, err := engine.PropagateStaleFromNodeTx(ctx, tx, g, n.NodeID, l.WorkerID)
					if err != nil {
						return err
					}
					emitted = append(emitted, stEvs...)
				}
				shouldCleanupWorktree = true
				shouldReconcile = true
				if gitCommit != nil {
					updateOutputCommit = gitCommit.CommitSHA
				}
			}
		}

		resp = SubmitResponse{
			GraphID:     g.GraphID,
			NodeID:      n.NodeID,
			State:       n.State,
			Passed:      gateRes.Passed,
			GateResults: gateRes.Results,
			Artifacts:   savedArts,
			Escalated:   escalated,
			NewMinTier:  n.EffectiveMinTier,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if shouldCleanupWorktree && lease.WorktreePath != "" && graph.RepoRoot != "" && r.GitWS != nil {
		_ = r.GitWS.RemoveWorktree(ctx, graph.RepoRoot, lease.WorktreePath)
	}
	if updateOutputCommit != "" && graph.RepoRoot != "" && r.GitWS != nil {
		_, _ = r.GitWS.UpdateOutputRef(ctx, graph.RepoRoot, graph.GraphID, updateOutputCommit)
	}
	r.Engine.EmitEvents(emitted)
	if shouldReconcile {
		_ = r.Engine.ReconcileGraph(ctx, graph.GraphID)
	}
	return &resp, nil
}

// SubmitVerifyReport completes a semantic verification lease.
func (r *Router) SubmitVerifyReport(ctx context.Context, req VerifyReportRequest) (*SubmitResponse, error) {
	agentOutHash, agentOutSize, agentOutSummary, hasAgentOut, err := r.resolveAgentOutputBlob(req.AgentOutput, req.AgentOutputArtifactHash, req.AgentOutputSummary)
	if err != nil {
		return nil, err
	}

	now := time.Now().Unix()
	var resp SubmitResponse
	var emitted []model.Event
	var shouldReconcile bool
	var graphID string

	err = r.Store.WithTx(ctx, func(tx store.Tx) error {
		l, err := tx.GetLease(ctx, req.LeaseID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
		if err != nil {
			return err
		}
		if l.Status != model.LeaseStatusActive || l.FencingToken != req.FencingToken || n.FencingToken != req.FencingToken {
			return &model.LeaseRevokedError{
				LeaseID: req.LeaseID,
				Message: fmt.Sprintf("verifier lease %q revoked or fencing token mismatch", req.LeaseID),
			}
		}
		if l.Role != model.LeaseRoleVerifier {
			return model.NewValidationError("lease %q is not a verifier lease", req.LeaseID)
		}
		g, err := tx.GetGraph(ctx, l.GraphID)
		if err != nil {
			return err
		}
		graphID = g.GraphID
		edges, err := tx.ListEdges(ctx, g.GraphID)
		if err != nil {
			return err
		}

		l.Status = model.LeaseStatusCompleted
		if err := tx.UpdateLease(ctx, *l); err != nil {
			return err
		}
		if hasAgentOut {
			outRec := model.NodeOutput{
				GraphID:    g.GraphID,
				NodeID:     n.NodeID,
				Attempt:    n.Attempt,
				Role:       model.LeaseRoleVerifier,
				WorkerID:   l.WorkerID,
				ArtifactID: agentOutHash,
				ByteSize:   agentOutSize,
				Summary:    agentOutSummary,
				CreatedAt:  now,
			}
			if err := tx.UpsertNodeOutput(ctx, outRec); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeOutputAttached", l.WorkerID, map[string]any{
				"node_id":     n.NodeID,
				"attempt":     n.Attempt,
				"role":        outRec.Role,
				"worker_id":   l.WorkerID,
				"artifact_id": outRec.ArtifactID,
				"byte_size":   outRec.ByteSize,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}
		vElapsed := now - l.ClaimedAt
		if vElapsed < 1 {
			vElapsed = 1
		}
		vTier := n.EffectiveMinTier
		if vw, wErr := tx.GetWorker(ctx, l.WorkerID); wErr == nil && vw != nil && vw.Tier.Valid() {
			vTier = vw.Tier
		}
		vShadow := req.CostUSD
		if vShadow == 0 {
			vShadow = r.shadowCostForTier(vTier)
		}
		n.SpentUSD += req.CostUSD
		n.ShadowSpentUSD += vShadow
		n.ComputeSec += vElapsed
		g.SpentUSD += req.CostUSD
		g.ShadowSpentUSD += vShadow
		g.ComputeSec += vElapsed
		g.UpdatedAt = now
		if err := tx.UpdateGraph(ctx, *g); err != nil {
			return err
		}

		escalated := false
		if !req.Report.Passed {
			report := &model.FailureReport{
				Class:        model.FailureGateFailed,
				Reason:       "semantic_verification_failed",
				Detail:       req.Report.Summary,
				VerifyReport: &req.Report,
				Timestamp:    now,
			}
			evs, esc, err := applyGateFailureTx(ctx, tx, g, n, report, l.WorkerID, now)
			if err != nil {
				return err
			}
			escalated = esc
			emitted = append(emitted, evs...)
		} else {
			n.LastError = nil
			if n.Contract.Verification.HumanGate != nil && n.Contract.Verification.HumanGate.Required {
				n.State = model.StateAwaitingHuman
			} else {
				digest, err := engine.ComputeInputDigestTx(ctx, tx, n, edges)
				if err != nil {
					return err
				}
				n.State = model.StateDone
				n.LastVerifiedInHash = digest
				shouldReconcile = true
			}
			if err := tx.UpsertNode(ctx, *n); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "SemanticVerificationPassed", l.WorkerID, map[string]any{
				"node_id": n.NodeID, "state": n.State, "summary": req.Report.Summary,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
		}

		resp = SubmitResponse{
			GraphID:    g.GraphID,
			NodeID:     n.NodeID,
			State:      n.State,
			Passed:     req.Report.Passed,
			Escalated:  escalated,
			NewMinTier: n.EffectiveMinTier,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	r.Engine.EmitEvents(emitted)
	if shouldReconcile {
		_ = r.Engine.ReconcileGraph(ctx, graphID)
	}
	return &resp, nil
}

// FailLease handles explicit worker failure reporting under the 3-class failure policy.
func (r *Router) FailLease(ctx context.Context, req FailRequest) (*model.Node, error) {
	class := req.Class
	if class == "" {
		switch strings.ToLower(strings.TrimSpace(req.Reason)) {
		case "blocked_by_spec":
			class = model.FailureBlockedBySpec
		case "infra_or_timeout", "timeout", "infra":
			class = model.FailureInfraOrTimeout
		default:
			class = model.FailureGateFailed
		}
	}

	now := time.Now().Unix()
	var updatedNode model.Node
	var emitted []model.Event

	err := r.Store.WithTx(ctx, func(tx store.Tx) error {
		l, err := tx.GetLease(ctx, req.LeaseID)
		if err != nil {
			return err
		}
		n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
		if err != nil {
			return err
		}
		if l.Status != model.LeaseStatusActive || l.FencingToken != req.FencingToken || n.FencingToken != req.FencingToken {
			return &model.LeaseRevokedError{
				LeaseID: req.LeaseID,
				Message: fmt.Sprintf("lease %q revoked or fencing token mismatch", req.LeaseID),
			}
		}
		g, err := tx.GetGraph(ctx, l.GraphID)
		if err != nil {
			return err
		}

		l.Status = model.LeaseStatusReleased
		if err := tx.UpdateLease(ctx, *l); err != nil {
			return err
		}
		n.FencingToken++

		report := &model.FailureReport{
			Class:     class,
			Reason:    req.Reason,
			Detail:    req.Detail,
			Timestamp: now,
		}

		switch class {
		case model.FailureBlockedBySpec:
			n.State = model.StateNeedsReplan
			n.LastError = report
			if err := tx.UpsertNode(ctx, *n); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeNeedsReplan", l.WorkerID, map[string]any{
				"node_id": n.NodeID, "reason": req.Reason, "detail": req.Detail,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)

		case model.FailureInfraOrTimeout:
			// Does NOT burn escalation budget; decrement attempt so retry count isn't penalized
			if n.Attempt > 0 {
				n.Attempt--
			}
			n.State = model.StateReady
			n.ReadySince = now
			n.LastError = report
			if err := tx.UpsertNode(ctx, *n); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeRequeuedInfra", l.WorkerID, map[string]any{
				"node_id": n.NodeID, "reason": req.Reason, "detail": req.Detail,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)

		default:
			evs, _, err := applyGateFailureTx(ctx, tx, g, n, report, l.WorkerID, now)
			if err != nil {
				return err
			}
			emitted = append(emitted, evs...)
		}

		updatedNode = *n
		return nil
	})
	if err != nil {
		return nil, err
	}

	r.Engine.EmitEvents(emitted)
	return &updatedNode, nil
}

// ReapExpiredLeases expires stale active leases, increments fencing tokens, and re-queues nodes under INFRA_OR_TIMEOUT.
func (r *Router) ReapExpiredLeases(ctx context.Context) (int, error) {
	now := time.Now().Unix()
	var expiredCount int
	var emitted []model.Event

	err := r.Store.WithTx(ctx, func(tx store.Tx) error {
		expired, err := tx.ListExpiredLeases(ctx, now)
		if err != nil {
			return err
		}
		for _, l := range expired {
			n, err := tx.GetNode(ctx, l.GraphID, l.NodeID)
			if err != nil {
				continue
			}
			g, err := tx.GetGraph(ctx, l.GraphID)
			if err != nil {
				continue
			}
			l.Status = model.LeaseStatusExpired
			if err := tx.UpdateLease(ctx, l); err != nil {
				return err
			}
			n.FencingToken++
			if l.Role == model.LeaseRoleExecutor {
				// INFRA_OR_TIMEOUT does NOT burn escalation budget
				if n.Attempt > 0 {
					n.Attempt--
				}
				n.State = model.StateReady
				n.ReadySince = now
			} else {
				// Verifier lease expired -> remain VERIFYING for another verifier
				n.State = model.StateVerifying
				n.ReadySince = now
			}
			n.LastError = &model.FailureReport{
				Class:     model.FailureInfraOrTimeout,
				Reason:    "lease_expired",
				Detail:    fmt.Sprintf("lease %s expired without heartbeat", l.LeaseID),
				Timestamp: now,
			}
			if err := tx.UpsertNode(ctx, *n); err != nil {
				return err
			}
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "LeaseExpired", "reaper", map[string]any{
				"lease_id":      l.LeaseID,
				"node_id":       n.NodeID,
				"worker_id":     l.WorkerID,
				"new_token":     n.FencingToken,
				"returned_to":   n.State,
			})
			if err != nil {
				return err
			}
			emitted = append(emitted, ev)
			expiredCount++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	r.Engine.EmitEvents(emitted)
	return expiredCount, nil
}

// StartReaper runs the background lease expiration loop until ctx is cancelled.
func (r *Router) StartReaper(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = r.ReapExpiredLeases(ctx)
			}
		}
	}()
}

// applyGateFailureTx implements the GATE_FAILED escalation policy from Section 5.3:
// - Attempt 1: retry same tier with FailureReport
// - Attempt 2+: escalate effective_min_tier (fast -> standard -> frontier)
// - Attempt >= max_retries: NEEDS_REPLAN
func applyGateFailureTx(ctx context.Context, tx store.Tx, g *model.Graph, n *model.Node, report *model.FailureReport, actorID string, now int64) ([]model.Event, bool, error) {
	var emitted []model.Event
	n.LastError = report
	maxRetries := n.Contract.Execution.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 3
	}

	escalated := false
	if n.Attempt >= maxRetries {
		n.State = model.StateNeedsReplan
		if err := tx.UpsertNode(ctx, *n); err != nil {
			return nil, false, err
		}
		ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeNeedsReplan", actorID, map[string]any{
			"node_id": n.NodeID,
			"attempt": n.Attempt,
			"reason":  report.Reason,
			"report":  report,
		})
		if err != nil {
			return nil, false, err
		}
		emitted = append(emitted, ev)
		return emitted, false, nil
	}

	if n.Attempt >= 2 {
		nextTier := n.EffectiveMinTier.Escalate()
		if nextTier != n.EffectiveMinTier {
			n.EffectiveMinTier = nextTier
			escalated = true
			ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "NodeTierEscalated", "router", map[string]any{
				"node_id":            n.NodeID,
				"attempt":            n.Attempt,
				"effective_min_tier": nextTier,
			})
			if err != nil {
				return nil, false, err
			}
			emitted = append(emitted, ev)
		}
	}

	n.State = model.StateReady
	n.ReadySince = now
	if err := tx.UpsertNode(ctx, *n); err != nil {
		return nil, false, err
	}
	ev, err := appendRouterEvent(ctx, tx, g.GraphID, g.Version, "GateFailed", actorID, map[string]any{
		"node_id":            n.NodeID,
		"attempt":            n.Attempt,
		"escalated":          escalated,
		"effective_min_tier": n.EffectiveMinTier,
		"report":             report,
	})
	if err != nil {
		return nil, false, err
	}
	emitted = append(emitted, ev)
	return emitted, escalated, nil
}

func appendRouterEvent(ctx context.Context, tx store.Tx, graphID string, version int64, eventType, actorID string, payload any) (model.Event, error) {
	b, err := json.Marshal(payload)
	if err != nil {
		return model.Event{}, err
	}
	ev := model.Event{
		GraphID:      graphID,
		GraphVersion: version,
		EventType:    eventType,
		ActorID:      actorID,
		Payload:      b,
		CreatedAt:    time.Now().Unix(),
	}
	seq, err := tx.AppendEvent(ctx, ev)
	if err != nil {
		return model.Event{}, err
	}
	ev.Seq = seq
	return ev, nil
}

func hasAllCaps(workerCaps, required []string) bool {
	if len(required) == 0 {
		return true
	}
	set := make(map[string]bool, len(workerCaps))
	for _, c := range workerCaps {
		set[strings.TrimSpace(c)] = true
	}
	if set["*"] {
		return true
	}
	for _, req := range required {
		req = strings.TrimSpace(req)
		if req == "" {
			continue
		}
		if !set[req] {
			return false
		}
	}
	return true
}

func tierFit(workerTier, reqTier model.Tier) float64 {
	diff := workerTier.Rank() - reqTier.Rank()
	switch diff {
	case 0:
		return 1.0
	case 1:
		return 0.5
	default:
		return 0.1
	}
}

func hasOtherEligibleModel(workers []model.Worker, current model.Worker, reqCaps []string, reqTier model.Tier, forbidWorkerID string, now int64) bool {
	for _, w := range workers {
		if now-w.LastSeenAt > 60 {
			continue
		}
		if w.WorkerID == current.WorkerID || w.WorkerID == forbidWorkerID {
			continue
		}
		if w.Model != "" && w.Model != current.Model && w.Tier.Rank() >= reqTier.Rank() && hasAllCaps(w.Capabilities, reqCaps) {
			return true
		}
	}
	return false
}

func hasIdleLowerTierWorker(workers []model.Worker, activeCount map[string]int, reqCaps []string, now int64) bool {
	for _, w := range workers {
		if now-w.LastSeenAt > 30 {
			continue
		}
		if w.Tier == model.TierFast && activeCount[w.WorkerID] < w.MaxConc && hasAllCaps(w.Capabilities, reqCaps) {
			return true
		}
	}
	return false
}

func (r *Router) resolveAgentOutputBlob(text, artifactHash, summary string) (hash string, byteSize int64, resolvedSummary string, hasOutput bool, err error) {
	if artifactHash == "" && text == "" {
		return "", 0, "", false, nil
	}
	if artifactHash != "" {
		raw, err := r.BlobStore.GetBytes(artifactHash)
		if err != nil {
			return "", 0, "", false, model.NewValidationError("invalid agent_output_artifact_hash %q: %v", artifactHash, err)
		}
		s := summary
		if s == "" {
			s = engine.SummarizeAgentOutput(string(raw))
		}
		return artifactHash, int64(len(raw)), s, true, nil
	}
	data := []byte(text)
	h, _, sz, err := r.BlobStore.PutBytes(data)
	if err != nil {
		return "", 0, "", false, fmt.Errorf("store agent output blob: %w", err)
	}
	s := summary
	if s == "" {
		s = engine.SummarizeAgentOutput(text)
	}
	return h, sz, s, true, nil
}
