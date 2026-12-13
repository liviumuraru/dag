package model

import (
	"encoding/json"
	"fmt"
	"strings"
)

// NodeKind identifies the execution class of a node.
type NodeKind string

const (
	NodeKindGeneric NodeKind = "generic"
	NodeKindCode    NodeKind = "code"
	NodeKindMerge   NodeKind = "merge"
	NodeKindGate    NodeKind = "gate"
)

func (k NodeKind) Valid() bool {
	switch k {
	case NodeKindGeneric, NodeKindCode, NodeKindMerge, NodeKindGate:
		return true
	default:
		return false
	}
}

// NodeState is the lifecycle state of a node.
type NodeState string

const (
	StateDraft         NodeState = "DRAFT"
	StateBlocked       NodeState = "BLOCKED"
	StateReady         NodeState = "READY"
	StateLeased        NodeState = "LEASED"
	StateRunning       NodeState = "RUNNING"
	StateVerifying     NodeState = "VERIFYING"
	StateAwaitingHuman NodeState = "AWAITING_HUMAN"
	StateDone          NodeState = "DONE"
	StateFailed        NodeState = "FAILED"
	StateStale         NodeState = "STALE"
	StateCancelled     NodeState = "CANCELLED"
	StateNeedsReplan   NodeState = "NEEDS_REPLAN"
)

func (s NodeState) IsActive() bool {
	return s == StateLeased || s == StateRunning || s == StateVerifying
}

func (s NodeState) IsTerminal() bool {
	return s == StateDone || s == StateCancelled
}

// Tier represents worker capability/cost tiers.
type Tier string

const (
	TierFast     Tier = "fast"
	TierStandard Tier = "standard"
	TierFrontier Tier = "frontier"
)

func (t Tier) Valid() bool {
	return t == TierFast || t == TierStandard || t == TierFrontier
}

func (t Tier) Rank() int {
	switch t {
	case TierFast:
		return 1
	case TierStandard:
		return 2
	case TierFrontier:
		return 3
	default:
		return 0
	}
}

// Escalate returns the next higher tier (capped at frontier).
func (t Tier) Escalate() Tier {
	switch t {
	case TierFast:
		return TierStandard
	case TierStandard:
		return TierFrontier
	default:
		return TierFrontier
	}
}

func ParseTier(s string) Tier {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "standard":
		return TierStandard
	case "frontier":
		return TierFrontier
	default:
		return TierFast
	}
}

// TierShadowRates defines per-attempt shadow-cost USD estimates by worker tier for subscription billing.
type TierShadowRates struct {
	FastUSDPerRun     float64 `json:"fast_usd_per_run"`
	StandardUSDPerRun float64 `json:"standard_usd_per_run"`
	FrontierUSDPerRun float64 `json:"frontier_usd_per_run"`
}

// DefaultTierShadowRates returns the default shadow-cost USD rates per attempt by tier.
func DefaultTierShadowRates() TierShadowRates {
	return TierShadowRates{
		FastUSDPerRun:     0.015,
		StandardUSDPerRun: 0.060,
		FrontierUSDPerRun: 0.250,
	}
}

// RateForTier returns the shadow-cost USD rate for a given tier.
func (r TierShadowRates) RateForTier(t Tier) float64 {
	switch t {
	case TierStandard:
		return r.StandardUSDPerRun
	case TierFrontier:
		return r.FrontierUSDPerRun
	default:
		return r.FastUSDPerRun
	}
}

// UtilizationSummary aggregates execution utilization, compute time, token counts, and shadow cost for a graph.
type UtilizationSummary struct {
	TotalAttempts     int                `json:"total_attempts"`
	CompletedAttempts int                `json:"completed_attempts"`
	ActiveLeases      int                `json:"active_leases"`
	TotalComputeSec   int64              `json:"total_compute_sec"`
	TotalInputTokens  int64              `json:"total_input_tokens"`
	TotalOutputTokens int64              `json:"total_output_tokens"`
	ActualSpentUSD    float64            `json:"actual_spent_usd"`
	ShadowSpentUSD    float64            `json:"shadow_spent_usd"`
	ZeroTokenMerges   int                `json:"zero_token_merges"`
	EarlyCutoffHits   int                `json:"early_cutoff_hits"`
	AttemptsByTier    map[string]int     `json:"attempts_by_tier,omitempty"`
	ShadowUSDByTier   map[string]float64 `json:"shadow_usd_by_tier,omitempty"`
	BillingMode       string             `json:"billing_mode"`
}

// EdgeKind distinguishes data-carrying edges from pure ordering constraints.
type EdgeKind string

const (
	EdgeKindData  EdgeKind = "DATA"
	EdgeKindOrder EdgeKind = "ORDER"
)

// LeaseRole distinguishes executor vs semantic verifier leases.
type LeaseRole string

const (
	LeaseRoleExecutor LeaseRole = "executor"
	LeaseRoleVerifier LeaseRole = "verifier"
)

// LeaseStatus tracks lease lifecycle.
type LeaseStatus string

const (
	LeaseStatusActive    LeaseStatus = "ACTIVE"
	LeaseStatusReleased  LeaseStatus = "RELEASED"
	LeaseStatusRevoked   LeaseStatus = "REVOKED"
	LeaseStatusExpired   LeaseStatus = "EXPIRED"
	LeaseStatusCompleted LeaseStatus = "COMPLETED"
)

// ArtifactType classifies node inputs and outputs.
type ArtifactType string

const (
	ArtifactTypeFile     ArtifactType = "file"
	ArtifactTypeJSON     ArtifactType = "json"
	ArtifactTypeText     ArtifactType = "text"
	ArtifactTypeGitTree  ArtifactType = "git_tree"
	ArtifactTypeGitPatch ArtifactType = "git_patch"
)

func (t ArtifactType) Valid() bool {
	switch t {
	case ArtifactTypeFile, ArtifactTypeJSON, ArtifactTypeText, ArtifactTypeGitTree, ArtifactTypeGitPatch:
		return true
	default:
		return false
	}
}

// FailureClass defines the three-class failure escalation policy.
type FailureClass string

const (
	FailureInfraOrTimeout FailureClass = "INFRA_OR_TIMEOUT"
	FailureGateFailed     FailureClass = "GATE_FAILED"
	FailureBlockedBySpec  FailureClass = "BLOCKED_BY_SPEC"
)

// Graph represents a persisted DAG workflow.
type Graph struct {
	GraphID        string   `json:"graph_id"`
	Title          string   `json:"title"`
	RepoRoot       string   `json:"repo_root,omitempty"`
	BaseCommit     string   `json:"base_commit,omitempty"`
	Version        int64    `json:"version"`
	Paused         bool     `json:"paused"`
	BudgetUSD      *float64 `json:"budget_usd,omitempty"`
	SpentUSD       float64  `json:"spent_usd"`
	ShadowSpentUSD float64  `json:"shadow_spent_usd,omitempty"`
	ComputeSec     int64    `json:"compute_sec,omitempty"`
	InputTokens    int64    `json:"input_tokens,omitempty"`
	OutputTokens   int64    `json:"output_tokens,omitempty"`
	CreatedAt      int64    `json:"created_at"`
	UpdatedAt      int64    `json:"updated_at"`
}

// Contract defines a node's declarative Definition of Done.
type Contract struct {
	ID            string           `json:"id" yaml:"id"`
	Title         string           `json:"title" yaml:"title"`
	Kind          NodeKind         `json:"kind" yaml:"kind"`
	Priority      int              `json:"priority" yaml:"priority"`
	Goal          string           `json:"goal" yaml:"goal"`
	Inputs        []InputSpec      `json:"inputs,omitempty" yaml:"inputs,omitempty"`
	Outputs       []OutputSpec     `json:"outputs,omitempty" yaml:"outputs,omitempty"`
	CodeWorkspace *CodeWorkspace   `json:"code_workspace,omitempty" yaml:"code_workspace,omitempty"`
	Execution     ExecutionSpec    `json:"execution,omitempty" yaml:"execution,omitempty"`
	Verification  VerificationSpec `json:"verification,omitempty" yaml:"verification,omitempty"`
	HintArtifacts []HintArtifact   `json:"hint_artifacts,omitempty" yaml:"hint_artifacts,omitempty"`
}

// Normalize fills sensible defaults on a contract.
func (c *Contract) Normalize() {
	if c.Kind == "" {
		c.Kind = NodeKindGeneric
	}
	if c.Title == "" {
		c.Title = c.ID
	}
	if c.Execution.MinTier == "" {
		c.Execution.MinTier = TierFast
	}
	if c.Execution.MaxRetries <= 0 {
		c.Execution.MaxRetries = 3
	}
	if c.Execution.TimeoutSec <= 0 {
		c.Execution.TimeoutSec = 600
	}
	if c.CodeWorkspace != nil && c.CodeWorkspace.Mode == "" {
		c.CodeWorkspace.Mode = "worktree"
	}
	if c.Verification.Semantic != nil && c.Verification.Semantic.MinTier == "" {
		c.Verification.Semantic.MinTier = TierStandard
	}
	for i := range c.Inputs {
		if c.Inputs[i].Required == nil {
			req := true
			c.Inputs[i].Required = &req
		}
	}
	for i := range c.Outputs {
		if c.Outputs[i].Required == nil {
			req := true
			c.Outputs[i].Required = &req
		}
	}
}

// Validate checks internal contract invariants.
func (c *Contract) Validate() error {
	if strings.TrimSpace(c.ID) == "" {
		return NewValidationError("contract.id is required")
	}
	if !c.Kind.Valid() {
		return NewValidationError("invalid node kind %q on node %q", c.Kind, c.ID)
	}
	if !c.Execution.MinTier.Valid() {
		return NewValidationError("invalid execution.min_tier %q on node %q", c.Execution.MinTier, c.ID)
	}
	seenIn := make(map[string]bool)
	for _, in := range c.Inputs {
		if in.Name == "" {
			return NewValidationError("node %q has input with empty name", c.ID)
		}
		if seenIn[in.Name] {
			return NewValidationError("node %q has duplicate input %q", c.ID, in.Name)
		}
		seenIn[in.Name] = true
		if in.Type != "" && !in.Type.Valid() {
			return NewValidationError("node %q input %q has invalid type %q", c.ID, in.Name, in.Type)
		}
	}
	seenOut := make(map[string]bool)
	for _, out := range c.Outputs {
		if out.Name == "" {
			return NewValidationError("node %q has output with empty name", c.ID)
		}
		if seenOut[out.Name] {
			return NewValidationError("node %q has duplicate output %q", c.ID, out.Name)
		}
		seenOut[out.Name] = true
		if out.Type != "" && !out.Type.Valid() {
			return NewValidationError("node %q output %q has invalid type %q", c.ID, out.Name, out.Type)
		}
	}
	if c.CodeWorkspace != nil {
		if c.CodeWorkspace.Mode != "worktree" && c.CodeWorkspace.Mode != "read_only" {
			return NewValidationError("node %q invalid code_workspace.mode %q", c.ID, c.CodeWorkspace.Mode)
		}
	}
	for _, g := range c.Verification.Deterministic {
		switch g.Type {
		case "cmd", "json_schema", "file_exists", "diff_scope":
		default:
			return NewValidationError("node %q gate %q has invalid type %q", c.ID, g.ID, g.Type)
		}
	}
	return nil
}

// OutputByName finds an output spec by name.
func (c *Contract) OutputByName(name string) (*OutputSpec, bool) {
	for i := range c.Outputs {
		if c.Outputs[i].Name == name {
			return &c.Outputs[i], true
		}
	}
	return nil, false
}

// InputByName finds an input spec by name.
func (c *Contract) InputByName(name string) (*InputSpec, bool) {
	for i := range c.Inputs {
		if c.Inputs[i].Name == name {
			return &c.Inputs[i], true
		}
	}
	return nil, false
}

type InputSpec struct {
	Name     string       `json:"name" yaml:"name"`
	FromNode string       `json:"from_node,omitempty" yaml:"from_node,omitempty"`
	Artifact string       `json:"artifact,omitempty" yaml:"artifact,omitempty"`
	Type     ArtifactType `json:"type" yaml:"type"`
	Required *bool        `json:"required,omitempty" yaml:"required,omitempty"`
}

func (i InputSpec) IsRequired() bool {
	if i.Required == nil {
		return true
	}
	return *i.Required
}

type OutputSpec struct {
	Name       string         `json:"name" yaml:"name"`
	Type       ArtifactType   `json:"type" yaml:"type"`
	Required   *bool          `json:"required,omitempty" yaml:"required,omitempty"`
	JSONSchema map[string]any `json:"json_schema,omitempty" yaml:"json_schema,omitempty"`
}

func (o OutputSpec) IsRequired() bool {
	if o.Required == nil {
		return true
	}
	return *o.Required
}

type CodeWorkspace struct {
	Mode       string   `json:"mode" yaml:"mode"` // read_only | worktree
	WriteScope []string `json:"write_scope,omitempty" yaml:"write_scope,omitempty"`
}

type ExecutionSpec struct {
	RequiredCapabilities []string `json:"required_capabilities,omitempty" yaml:"required_capabilities,omitempty"`
	MinTier              Tier     `json:"min_tier,omitempty" yaml:"min_tier,omitempty"`
	MaxRetries           int      `json:"max_retries,omitempty" yaml:"max_retries,omitempty"`
	TimeoutSec           int      `json:"timeout_sec,omitempty" yaml:"timeout_sec,omitempty"`
	BudgetUSD            *float64 `json:"budget_usd,omitempty" yaml:"budget_usd,omitempty"`
	ReverifyBeforeRerun  bool     `json:"reverify_before_rerun,omitempty" yaml:"reverify_before_rerun,omitempty"`
	EstWeight            float64  `json:"est_weight,omitempty" yaml:"est_weight,omitempty"`
}

type VerificationSpec struct {
	Deterministic []DeterministicGate `json:"deterministic,omitempty" yaml:"deterministic,omitempty"`
	Semantic      *SemanticGate       `json:"semantic,omitempty" yaml:"semantic,omitempty"`
	HumanGate     *HumanGate          `json:"human_gate,omitempty" yaml:"human_gate,omitempty"`
}

type DeterministicGate struct {
	ID           string         `json:"id" yaml:"id"`
	Type         string         `json:"type" yaml:"type"` // diff_scope | cmd | json_schema | file_exists
	AllowedPaths []string       `json:"allowed_paths,omitempty" yaml:"allowed_paths,omitempty"`
	Cmd          string         `json:"cmd,omitempty" yaml:"cmd,omitempty"`
	TimeoutSec   int            `json:"timeout_sec,omitempty" yaml:"timeout_sec,omitempty"`
	TargetOutput string         `json:"target_output,omitempty" yaml:"target_output,omitempty"`
	JSONSchema   map[string]any `json:"json_schema,omitempty" yaml:"json_schema,omitempty"`
	Path         string         `json:"path,omitempty" yaml:"path,omitempty"`
}

type SemanticGate struct {
	Required             bool     `json:"required" yaml:"required"`
	ForbidSameWorker     bool     `json:"forbid_same_worker" yaml:"forbid_same_worker"`
	PreferDifferentModel bool     `json:"prefer_different_model" yaml:"prefer_different_model"`
	VerifierCapabilities []string `json:"verifier_capabilities,omitempty" yaml:"verifier_capabilities,omitempty"`
	MinTier              Tier     `json:"min_tier,omitempty" yaml:"min_tier,omitempty"`
	Rubric               string   `json:"rubric,omitempty" yaml:"rubric,omitempty"`
	ForceOnStale         bool     `json:"force_on_stale,omitempty" yaml:"force_on_stale,omitempty"`
}

type HumanGate struct {
	Required bool   `json:"required" yaml:"required"`
	Prompt   string `json:"prompt,omitempty" yaml:"prompt,omitempty"`
}

// HintArtifact attaches partial/draft artifacts (e.g. from SPLIT_NODE of a RUNNING node).
type HintArtifact struct {
	Name       string       `json:"name" yaml:"name"`
	ArtifactID string       `json:"artifact_id" yaml:"artifact_id"`
	Type       ArtifactType `json:"type" yaml:"type"`
	Note       string       `json:"note,omitempty" yaml:"note,omitempty"`
}

// Node is the materialized projection of a task node in a graph.
type Node struct {
	GraphID            string         `json:"graph_id"`
	NodeID             string         `json:"node_id"`
	Kind               NodeKind       `json:"kind"`
	State              NodeState      `json:"state"`
	Paused             bool           `json:"paused"`
	Priority           int            `json:"priority"`
	CriticalPathWeight float64        `json:"critical_path_weight"`
	Contract           Contract       `json:"contract"`
	SpecHash           string         `json:"spec_hash"`
	LastVerifiedInHash string         `json:"last_verified_in_hash,omitempty"`
	Attempt            int            `json:"attempt"`
	FencingToken       int64          `json:"fencing_token"`
	EffectiveMinTier   Tier           `json:"effective_min_tier"`
	LastExecutorID     string         `json:"last_executor_id,omitempty"`
	LastExecutorModel  string         `json:"last_executor_model,omitempty"`
	LastError          *FailureReport `json:"last_error,omitempty"`
	ReadySince         int64          `json:"ready_since,omitempty"`
	SpentUSD           float64        `json:"spent_usd,omitempty"`
	ShadowSpentUSD     float64        `json:"shadow_spent_usd,omitempty"`
	ComputeSec         int64          `json:"compute_sec,omitempty"`
	InputTokens        int64          `json:"input_tokens,omitempty"`
	OutputTokens       int64          `json:"output_tokens,omitempty"`
	Draining           bool           `json:"draining,omitempty"`
}

// Edge connects two nodes in a graph.
type Edge struct {
	GraphID      string   `json:"graph_id"`
	FromNode     string   `json:"from_node"`
	ToNode       string   `json:"to_node"`
	EdgeKind     EdgeKind `json:"edge_kind"`
	FromArtifact string   `json:"from_artifact,omitempty"`
	ToInput      string   `json:"to_input,omitempty"`
}

// Lease represents an active or historical exclusive claim on a node.
type Lease struct {
	LeaseID      string      `json:"lease_id"`
	GraphID      string      `json:"graph_id"`
	NodeID       string      `json:"node_id"`
	Role         LeaseRole   `json:"role"`
	WorkerID     string      `json:"worker_id"`
	FencingToken int64       `json:"fencing_token"`
	WorktreePath string      `json:"worktree_path,omitempty"`
	BranchName   string      `json:"branch_name,omitempty"`
	BaseCommit   string      `json:"base_commit,omitempty"`
	ClaimedAt    int64       `json:"claimed_at"`
	HeartbeatAt  int64       `json:"heartbeat_at"`
	ExpiresAt    int64       `json:"expires_at"`
	Status       LeaseStatus `json:"status"`
}

// Artifact stores a content-addressed output emitted by a node attempt.
type Artifact struct {
	RecordID     string         `json:"record_id,omitempty"`
	ArtifactID   string         `json:"artifact_id"` // sha256 content hash
	GraphID      string         `json:"graph_id"`
	NodeID       string         `json:"node_id"`
	Attempt      int            `json:"attempt"`
	Name         string         `json:"name"`
	ArtifactType ArtifactType   `json:"artifact_type"`
	StorageURI   string         `json:"storage_uri"`
	Meta         map[string]any `json:"meta"`
	CreatedAt    int64          `json:"created_at"`
}

// NodeOutput stores a content-addressed full agent output or execution transcript for a node attempt.
// Strictly isolated for human/operator inspection and audit—never forwarded to downstream worker leases.
type NodeOutput struct {
	OutputID   string    `json:"output_id"`
	GraphID    string    `json:"graph_id"`
	NodeID     string    `json:"node_id"`
	Attempt    int       `json:"attempt"`
	Role       LeaseRole `json:"role"`
	WorkerID   string    `json:"worker_id,omitempty"`
	ArtifactID string    `json:"artifact_id"` // sha256 content hash in BlobStore
	ByteSize   int64     `json:"byte_size"`
	Summary    string    `json:"summary,omitempty"`
	CreatedAt  int64     `json:"created_at"`
}

// GitTreeMeta returns strongly-typed git metadata if present on an artifact.
func (a Artifact) GitCommitSHA() string {
	if a.Meta == nil {
		return ""
	}
	if s, ok := a.Meta["commit_sha"].(string); ok {
		return s
	}
	return ""
}

func (a Artifact) GitBaseSHA() string {
	if a.Meta == nil {
		return ""
	}
	if s, ok := a.Meta["base_sha"].(string); ok {
		return s
	}
	return ""
}

func (a Artifact) GitTreeSHA() string {
	if a.Meta == nil {
		return ""
	}
	if s, ok := a.Meta["tree_sha"].(string); ok {
		return s
	}
	return ""
}

// Worker describes a registered agent or worker process.
type Worker struct {
	WorkerID     string   `json:"worker_id"`
	Runtime      string   `json:"runtime"` // claude-code | codex | gemini | sdk | human
	Model        string   `json:"model"`
	Tier         Tier     `json:"tier"`
	Capabilities []string `json:"capabilities"`
	CostInMTok   float64  `json:"cost_in_mtok"`
	CostOutMTok  float64  `json:"cost_out_mtok"`
	MaxConc      int      `json:"max_conc"`
	LastSeenAt   int64    `json:"last_seen_at"`
}

// Event is an immutable audit and streaming entry in the event log.
type Event struct {
	Seq          int64           `json:"seq"`
	GraphID      string          `json:"graph_id"`
	GraphVersion int64           `json:"graph_version"`
	EventType    string          `json:"event_type"`
	ActorID      string          `json:"actor_id"`
	Payload      json.RawMessage `json:"payload"`
	CreatedAt    int64           `json:"created_at"`
}

// GateResult captures the outcome of one deterministic verification gate.
type GateResult struct {
	GateID       string   `json:"gate_id"`
	Type         string   `json:"type"`
	Passed       bool     `json:"passed"`
	ExitCode     int      `json:"exit_code,omitempty"`
	StdoutTail   string   `json:"stdout_tail,omitempty"`
	StderrTail   string   `json:"stderr_tail,omitempty"`
	Error        string   `json:"error,omitempty"`
	Violations   []string `json:"violations,omitempty"`
	DurationMs   int64    `json:"duration_ms"`
}

// VerifyReport captures semantic verifier feedback.
type VerifyReport struct {
	Passed   bool            `json:"passed"`
	Summary  string          `json:"summary,omitempty"`
	Findings []RubricFinding `json:"findings,omitempty"`
}

type RubricFinding struct {
	Criterion string `json:"criterion,omitempty"`
	Severity  string `json:"severity,omitempty"` // error | warning | info
	File      string `json:"file,omitempty"`
	Line      int    `json:"line,omitempty"`
	Field     string `json:"field,omitempty"`
	Message   string `json:"message"`
}

// FailureReport is attached to Node.LastError and sent to retry workers.
type FailureReport struct {
	Class               FailureClass   `json:"class"`
	Reason              string         `json:"reason,omitempty"`
	Detail              string         `json:"detail,omitempty"`
	GateResults         []GateResult   `json:"gate_results,omitempty"`
	VerifyReport        *VerifyReport  `json:"verify_report,omitempty"`
	ConflictFiles       []string       `json:"conflict_files,omitempty"`
	ReverifyFailureDiff string         `json:"reverify_failure_diff,omitempty"`
	Timestamp           int64          `json:"timestamp"`
}

// PlanSpec is the declarative YAML/JSON graph plan format for `dag plan apply`.
type PlanSpec struct {
	Title        string     `json:"title,omitempty" yaml:"title,omitempty"`
	BudgetUSD    *float64   `json:"budget_usd,omitempty" yaml:"budget_usd,omitempty"`
	StrictScopes bool       `json:"strict_scopes,omitempty" yaml:"strict_scopes,omitempty"`
	Nodes        []Contract `json:"nodes" yaml:"nodes"`
	Edges        []EdgeSpec `json:"edges,omitempty" yaml:"edges,omitempty"`
}

type EdgeSpec struct {
	From         string   `json:"from" yaml:"from"`
	To           string   `json:"to" yaml:"to"`
	Kind         EdgeKind `json:"kind,omitempty" yaml:"kind,omitempty"`
	FromArtifact string   `json:"from_artifact,omitempty" yaml:"from_artifact,omitempty"`
	ToInput      string   `json:"to_input,omitempty" yaml:"to_input,omitempty"`
}

// OnActivePolicy governs how mutations handle active nodes.
type OnActivePolicy string

const (
	OnActivePreempt             OnActivePolicy = "PREEMPT"
	OnActiveDrainThenReconcile  OnActivePolicy = "DRAIN_THEN_RECONCILE"
	OnActiveReject              OnActivePolicy = "REJECT"
)

// MutationOpType enumerates all supported atomic graph mutation operations.
type MutationOpType string

const (
	OpAddNode         MutationOpType = "ADD_NODE"
	OpRemoveNode      MutationOpType = "REMOVE_NODE"
	OpEditContract    MutationOpType = "EDIT_CONTRACT"
	OpAddEdge         MutationOpType = "ADD_EDGE"
	OpRemoveEdge      MutationOpType = "REMOVE_EDGE"
	OpSplitNode       MutationOpType = "SPLIT_NODE"
	OpMergeNodes      MutationOpType = "MERGE_NODES"
	OpPauseSubgraph   MutationOpType = "PAUSE_SUBGRAPH"
	OpResumeSubgraph  MutationOpType = "RESUME_SUBGRAPH"
	OpForceInvalidate MutationOpType = "FORCE_INVALIDATE"
	OpEscalateTier    MutationOpType = "ESCALATE_TIER"
	OpApproveGate     MutationOpType = "APPROVE_GATE"
	OpRejectGate      MutationOpType = "REJECT_GATE"
	OpCancelNode      MutationOpType = "CANCEL_NODE"
	OpEditGraph       MutationOpType = "EDIT_GRAPH"
)

// MutateRequest is the payload for POST /v1/graphs/{id}/mutate.
type MutateRequest struct {
	ExpectedVersion int64          `json:"expected_version"`
	OnActive        OnActivePolicy `json:"on_active,omitempty"`
	StrictScopes    bool           `json:"strict_scopes,omitempty"`
	Operations      []MutationOp   `json:"operations"`
}

// MutationOp represents one operation inside an atomic mutation batch.
type MutationOp struct {
	Op           MutationOpType    `json:"op" yaml:"op"`
	NodeID       string            `json:"node_id,omitempty" yaml:"node_id,omitempty"`
	Contract     *Contract         `json:"contract,omitempty" yaml:"contract,omitempty"`
	Edge         *EdgeSpec         `json:"edge,omitempty" yaml:"edge,omitempty"`
	SubNodes     []Contract        `json:"sub_nodes,omitempty" yaml:"sub_nodes,omitempty"`
	InternalEdges []EdgeSpec       `json:"internal_edges,omitempty" yaml:"internal_edges,omitempty"`
	InMap        map[string]string `json:"in_map,omitempty" yaml:"in_map,omitempty"`   // old_input_or_parent -> sub_node_id (or "sub_node:input")
	OutMap       map[string]string `json:"out_map,omitempty" yaml:"out_map,omitempty"` // old_output_name -> sub_node_id (or "sub_node:output")
	TargetIDs    []string          `json:"target_ids,omitempty" yaml:"target_ids,omitempty"`
	MergedNode   *Contract         `json:"merged_node,omitempty" yaml:"merged_node,omitempty"`
	TargetTier   Tier              `json:"target_tier,omitempty" yaml:"target_tier,omitempty"`
	Reason       string            `json:"reason,omitempty" yaml:"reason,omitempty"`
	All          bool              `json:"all,omitempty" yaml:"all,omitempty"`
	Title        string            `json:"title,omitempty" yaml:"title,omitempty"`
	BudgetUSD    *float64          `json:"budget_usd,omitempty" yaml:"budget_usd,omitempty"`
	ClearBudget  bool              `json:"clear_budget,omitempty" yaml:"clear_budget,omitempty"`
}

// MutateResult summarizes an atomic graph mutation.
type MutateResult struct {
	GraphID        string   `json:"graph_id"`
	NewVersion     int64    `json:"new_version"`
	EventsEmitted  int      `json:"events_emitted"`
	Warnings       []string `json:"warnings,omitempty"`
	StaledNodes    []string `json:"staled_nodes,omitempty"`
	PreemptedNodes []string `json:"preempted_nodes,omitempty"`
}

// GraphSnapshot is the complete state of a graph returned by GET /v1/graphs/{id} and WS initial frame.
type GraphSnapshot struct {
	Graph        Graph               `json:"graph"`
	Nodes        []Node              `json:"nodes"`
	Edges        []Edge              `json:"edges"`
	ActiveLeases []Lease             `json:"active_leases"`
	Artifacts    []Artifact          `json:"artifacts"`
	Outputs      []NodeOutput        `json:"outputs,omitempty"`
	Workers      []Worker            `json:"workers"`
	LastSeq      int64               `json:"last_seq"`
	CriticalPath []string            `json:"critical_path"`
	Utilization  *UtilizationSummary `json:"utilization,omitempty"`
}

// GraphVersionSummary describes metadata for a persisted OCC version snapshot of a graph.
type GraphVersionSummary struct {
	GraphID   string `json:"graph_id"`
	Version   int64  `json:"version"`
	Title     string `json:"title"`
	ActorID   string `json:"actor_id,omitempty"`
	Summary   string `json:"summary,omitempty"`
	NodeCount int    `json:"node_count"`
	EdgeCount int    `json:"edge_count"`
	CreatedAt int64  `json:"created_at"`
	IsCurrent bool   `json:"is_current,omitempty"`
}

// GraphVersionRecord stores a persisted OCC version summary alongside its full GraphSnapshot.
type GraphVersionRecord struct {
	GraphVersionSummary
	Snapshot GraphSnapshot `json:"snapshot"`
}

// RestoreVersionRequest is the payload for POST /v1/graphs/{id}/versions/{version}/restore.
type RestoreVersionRequest struct {
	ExpectedVersion int64          `json:"expected_version"`
	OnActive        OnActivePolicy `json:"on_active,omitempty"`
}

// Semantic Error Types mapped to HTTP status codes and CLI exit codes.

// ValidationError -> HTTP 400/422, CLI exit code 2.
type ValidationError struct {
	Message string `json:"message"`
}

func (e *ValidationError) Error() string { return e.Message }

func NewValidationError(format string, args ...any) *ValidationError {
	return &ValidationError{Message: fmt.Sprintf(format, args...)}
}

// ConflictError -> HTTP 409, CLI exit code 3.
type ConflictError struct {
	Code           string  `json:"code"` // OCC_CONFLICT | NODE_ACTIVE
	Message        string  `json:"message"`
	CurrentVersion int64   `json:"current_version"`
	MissingEvents  []Event `json:"missing_events,omitempty"`
}

func (e *ConflictError) Error() string { return e.Message }

// LeaseRevokedError -> HTTP 409, CLI exit code 5.
type LeaseRevokedError struct {
	LeaseID string `json:"lease_id"`
	Message string `json:"message"`
}

func (e *LeaseRevokedError) Error() string { return e.Message }

// NotFoundError -> HTTP 404.
type NotFoundError struct {
	Message string `json:"message"`
}

func (e *NotFoundError) Error() string { return e.Message }

// NoWorkError -> HTTP 204/404, CLI exit code 4.
type NoWorkError struct {
	Message string `json:"message"`
}

func (e *NoWorkError) Error() string { return e.Message }
