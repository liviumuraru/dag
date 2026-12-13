package runner

import (
	"context"
	"io"
	"strings"
	"time"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

// RoleBoth allows a worker to claim both executor and verifier leases.
const RoleBoth model.LeaseRole = "both"

// Pool execution terminal status values.
const (
	PoolStatusDone      = "DONE"
	PoolStatusStalled   = "STALLED"
	PoolStatusCancelled = "CANCELLED"
	PoolStatusTimeout   = "TIMEOUT"
)

// RunRequest describes a single headless agent invocation against a Backend.
type RunRequest struct {
	WorkDir    string
	Model      string
	Prompt     string
	Role       model.LeaseRole
	ReadOnly   bool
	Sandbox    bool
	JSONSchema string
	Timeout    time.Duration
	ExtraArgs  []string
	Env        []string
	OnLogChunk func(stream, text string)
}

// RunResult captures the output and usage metrics from a Backend execution.
type RunResult struct {
	FinalText    string
	Transcript   string
	InputTokens  int64
	OutputTokens int64
	CostUSD      float64
	ExitCode     int
}

// Backend executes a single prompt against an agent runtime (e.g., agy, claude, codex, custom).
type Backend interface {
	Name() string
	Run(ctx context.Context, req RunRequest) (*RunResult, error)
}

// BackendFactory constructs a Backend for the requested runtime name and optional custom command template.
type BackendFactory func(runtimeName, cmdTemplate string) (Backend, error)

// PreparedRun holds the hydrated prompt and temporary staging paths for a claimed node attempt.
type PreparedRun struct {
	Prompt     string
	WorkDir    string
	StagingDir string
	InputDir   string
	OutputDir  string
	ReadOnly   bool
	JSONSchema string
}

// BlockedSignal indicates that an executor determined the node contract is blocked by spec.
type BlockedSignal struct {
	Reason string
	Detail string
}

// Prompter builds contract-scoped prompts, hydrates input artifacts, collects executor outputs,
// and parses semantic verifier reports.
type Prompter interface {
	Prepare(ctx context.Context, api API, claim *router.ClaimResponse, stagingRoot string) (*PreparedRun, error)
	CollectExecutorOutputs(prep *PreparedRun, claim *router.ClaimResponse) ([]router.SubmitArtifactSpec, *BlockedSignal, error)
	ParseVerifyReport(finalText string) (*model.VerifyReport, error)
}

// WorkerConfig configures a single headless worker loop.
type WorkerConfig struct {
	GraphID        string
	WorkerID       string
	Role           model.LeaseRole // executor | verifier | both
	Tier           model.Tier
	Runtime        string
	Model          string
	Caps           []string
	Wait           time.Duration
	Once           bool
	MaxTasks       int
	Sandbox        bool
	ExtraArgs      []string
	CmdTemplate    string
	StagingRoot    string
	BackendFactory BackendFactory
	Prompter       Prompter
	LogWriter      io.Writer
}

// PoolConfig configures a managed pool of headless workers driving a graph to completion.
type PoolConfig struct {
	GraphID         string
	PlanPath        string
	RepoRoot        string
	Concurrency     int
	RuntimeOverride string
	ModelOverride   string
	FastModel       string
	StandardModel   string
	FrontierModel   string
	VerifierRuntime string
	VerifierModel   string
	CmdTemplate     string
	Sandbox         bool
	ExtraArgs       []string
	NoVerify        bool
	ApplyOnSuccess  bool
	Timeout         time.Duration
	PollInterval    time.Duration
	StagingRoot     string
	TierConfig      *config.Config
	BackendFactory  BackendFactory
	Prompter        Prompter
	LogWriter       io.Writer
}

// PoolSummary reports the final status and metrics of a Pool run.
type PoolSummary struct {
	GraphID       string                    `json:"graph_id"`
	Status        string                    `json:"status"` // DONE | STALLED | CANCELLED | TIMEOUT
	DurationSec   float64                   `json:"duration_sec"`
	DoneNodes     int                       `json:"done_nodes"`
	TotalNodes    int                       `json:"total_nodes"`
	FailedNodes   []string                  `json:"failed_nodes,omitempty"`
	BlockedNodes  []string                  `json:"blocked_nodes,omitempty"`
	Utilization   *model.UtilizationSummary `json:"utilization,omitempty"`
	AppliedBranch string                    `json:"applied_branch,omitempty"`
}

// ResolveTierAgent resolves the effective runtime and model for a tier given base config and CLI overrides.
// Precedence for model: tier-specific override (fastModel/standardModel/frontierModel) > modelOverride > cfg > defaults.
// Precedence for runtime: runtimeOverride > cfg > defaults.
func ResolveTierAgent(cfg *config.Config, tier model.Tier, runtimeOverride, modelOverride, fastModel, standardModel, frontierModel string) (runtimeName, modelName string) {
	if !tier.Valid() {
		tier = model.TierStandard
	}
	def := config.DefaultConfig()
	defAgent := def.TierAgents[string(tier)]

	runtimeName = defAgent.Runtime
	modelName = defAgent.Model

	if cfg != nil && cfg.TierAgents != nil {
		if ta, ok := cfg.TierAgents[string(tier)]; ok {
			if s := strings.TrimSpace(ta.Runtime); s != "" {
				runtimeName = s
			}
			if s := strings.TrimSpace(ta.Model); s != "" {
				modelName = s
			}
		}
	}

	if s := strings.TrimSpace(runtimeOverride); s != "" {
		runtimeName = s
	}
	if s := strings.TrimSpace(modelOverride); s != "" {
		modelName = s
	}

	switch tier {
	case model.TierFast:
		if s := strings.TrimSpace(fastModel); s != "" {
			modelName = s
		}
	case model.TierStandard:
		if s := strings.TrimSpace(standardModel); s != "" {
			modelName = s
		}
	case model.TierFrontier:
		if s := strings.TrimSpace(frontierModel); s != "" {
			modelName = s
		}
	}

	return runtimeName, modelName
}
