package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liviumuraru/dag/internal/model"
	"gopkg.in/yaml.v3"
)

const (
	defaultPoolConcurrency  = 4
	defaultPoolPollInterval = 500 * time.Millisecond
)

// Pool drives a dag graph to completion using a tier-aware pool of headless workers.
type Pool struct {
	api API
	cfg PoolConfig
}

// NewPool validates cfg and returns a configured Pool orchestrator.
func NewPool(api API, cfg PoolConfig) (*Pool, error) {
	if api == nil {
		return nil, model.NewValidationError("pool api is required")
	}
	if cfg.BackendFactory == nil {
		return nil, model.NewValidationError("pool BackendFactory is required")
	}
	if cfg.Prompter == nil {
		return nil, model.NewValidationError("pool Prompter is required")
	}
	if strings.TrimSpace(cfg.GraphID) == "" {
		return nil, model.NewValidationError("pool GraphID is required")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = defaultPoolConcurrency
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPoolPollInterval
	}
	if strings.TrimSpace(cfg.StagingRoot) == "" {
		cfg.StagingRoot = filepath.Join(os.TempDir(), "dag-runner-staging")
	}
	if cfg.LogWriter == nil {
		cfg.LogWriter = io.Discard
	}
	return &Pool{
		api: api,
		cfg: cfg,
	}, nil
}

type workDemand struct {
	Role model.LeaseRole
	Tier model.Tier
	Caps []string
}

type demandState struct {
	mu      sync.RWMutex
	demands []workDemand
}

func (d *demandState) Set(items []workDemand) {
	d.mu.Lock()
	d.demands = items
	d.mu.Unlock()
}

func (d *demandState) Get() []workDemand {
	d.mu.RLock()
	out := make([]workDemand, len(d.demands))
	copy(out, d.demands)
	d.mu.RUnlock()
	return out
}

// Run optionally applies a plan, launches tier-aware workers, and monitors the graph
// until all nodes reach a terminal state (DONE), the graph stalls (STALLED), or ctx/Timeout ends.
func (p *Pool) Run(ctx context.Context) (*PoolSummary, error) {
	start := time.Now()

	runCtx := ctx
	var cancelTimeout context.CancelFunc
	if p.cfg.Timeout > 0 {
		runCtx, cancelTimeout = context.WithTimeout(ctx, p.cfg.Timeout)
		defer cancelTimeout()
	}

	if strings.TrimSpace(p.cfg.PlanPath) != "" {
		plan, err := loadPlanFile(p.cfg.PlanPath)
		if err != nil {
			return nil, err
		}
		if _, err := p.api.ApplyPlan(runCtx, p.cfg.GraphID, p.cfg.RepoRoot, "dag-runner-pool", *plan); err != nil {
			return nil, fmt.Errorf("apply plan %q to graph %q: %w", p.cfg.PlanPath, p.cfg.GraphID, err)
		}
	}

	// Fetch initial snapshot to seed demand and short-circuit if already terminal/stalled.
	lastSnap, err := p.api.GetGraph(runCtx, p.cfg.GraphID)
	if err != nil {
		return nil, fmt.Errorf("get graph %q: %w", p.cfg.GraphID, err)
	}

	if status, stallErr := p.evaluateSnapshot(lastSnap); status != "" {
		return p.finalize(ctx, lastSnap, status, start, stallErr)
	}

	demands := &demandState{}
	demands.Set(extractWorkDemands(lastSnap, p.cfg.NoVerify))

	poolCtx, cancelPool := context.WithCancel(runCtx)
	defer cancelPool()

	notifyPoll := make(chan struct{}, 1)
	triggerPoll := func() {
		select {
		case notifyPoll <- struct{}{}:
		default:
		}
	}

	var rr atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < p.cfg.Concurrency; i++ {
		slotIdx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.runSlot(poolCtx, slotIdx, demands, &rr, triggerPoll)
		}()
	}

	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			cancelPool()
			wg.Wait()
			status := PoolStatusCancelled
			if errors.Is(runCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
				status = PoolStatusTimeout
			} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				status = PoolStatusTimeout
			}
			// Best-effort refresh of snapshot for accurate summary.
			refreshCtx, cancelRefresh := context.WithTimeout(context.Background(), 2*time.Second)
			if snap, gErr := p.api.GetGraph(refreshCtx, p.cfg.GraphID); gErr == nil && snap != nil {
				lastSnap = snap
			}
			cancelRefresh()
			return p.finalize(ctx, lastSnap, status, start, runCtx.Err())

		case <-ticker.C:
		case <-notifyPoll:
		}

		snap, err := p.api.GetGraph(runCtx, p.cfg.GraphID)
		if err != nil {
			if runCtx.Err() != nil {
				continue
			}
			p.logf("[pool/%s] poll GetGraph error: %v\n", p.cfg.GraphID, err)
			continue
		}
		lastSnap = snap
		demands.Set(extractWorkDemands(snap, p.cfg.NoVerify))

		if status, stallErr := p.evaluateSnapshot(snap); status != "" {
			cancelPool()
			wg.Wait()
			return p.finalize(ctx, snap, status, start, stallErr)
		}
	}
}

func (p *Pool) runSlot(ctx context.Context, slotIdx int, demands *demandState, rr *atomic.Uint64, triggerPoll func()) {
	claimWait := min(p.cfg.PollInterval, 250*time.Millisecond)
	if claimWait <= 0 {
		claimWait = 100 * time.Millisecond
	}

	for {
		if ctx.Err() != nil {
			return
		}

		items := demands.Get()
		if len(items) == 0 {
			timer := time.NewTimer(claimWait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}

		idx := int((rr.Add(1) - 1) % uint64(len(items)))
		d := items[idx]

		rt, mdl := ResolveTierAgent(
			p.cfg.TierConfig,
			d.Tier,
			p.cfg.RuntimeOverride,
			p.cfg.ModelOverride,
			p.cfg.FastModel,
			p.cfg.StandardModel,
			p.cfg.FrontierModel,
		)
		workerID := fmt.Sprintf("pool-exec-%d-%s", slotIdx+1, d.Tier)
		if d.Role == model.LeaseRoleVerifier {
			workerID = fmt.Sprintf("pool-verifier-%d-%s", slotIdx+1, d.Tier)
			if s := strings.TrimSpace(p.cfg.VerifierRuntime); s != "" {
				rt = s
			}
			if s := strings.TrimSpace(p.cfg.VerifierModel); s != "" {
				mdl = s
			}
		}

		w, err := NewWorker(p.api, WorkerConfig{
			GraphID:        p.cfg.GraphID,
			WorkerID:       workerID,
			Role:           d.Role,
			Tier:           d.Tier,
			Runtime:        rt,
			Model:          mdl,
			Caps:           d.Caps,
			Wait:           claimWait,
			Once:           true,
			Sandbox:        p.cfg.Sandbox,
			ExtraArgs:      p.cfg.ExtraArgs,
			CmdTemplate:    p.cfg.CmdTemplate,
			StagingRoot:    p.cfg.StagingRoot,
			BackendFactory: p.cfg.BackendFactory,
			Prompter:       p.cfg.Prompter,
			LogWriter:      p.cfg.LogWriter,
		})
		if err != nil {
			p.logf("[pool/%s] slot %d worker init error: %v\n", p.cfg.GraphID, slotIdx+1, err)
			timer := time.NewTimer(claimWait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}

		handled, err := w.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logf("[pool/%s] slot %d RunOnce error: %v\n", p.cfg.GraphID, slotIdx+1, err)
		}
		if handled {
			triggerPoll()
			continue
		}

		// No work matched this (role, tier) right now; yield briefly before trying next demand.
		timer := time.NewTimer(min(claimWait, 50*time.Millisecond))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (p *Pool) evaluateSnapshot(snap *model.GraphSnapshot) (status string, err error) {
	if snap == nil {
		return "", nil
	}
	if len(snap.Nodes) == 0 {
		return PoolStatusDone, nil
	}

	allTerminal := true
	hasActive := len(snap.ActiveLeases) > 0
	hasClaimableReady := false

	activeLeaseNodes := make(map[string]bool, len(snap.ActiveLeases))
	for _, l := range snap.ActiveLeases {
		activeLeaseNodes[l.NodeID] = true
	}

	var failedNodes, blockedNodes []string
	for _, n := range snap.Nodes {
		if !n.State.IsTerminal() {
			allTerminal = false
		}
		if n.State.IsActive() {
			if n.State == model.StateVerifying && p.cfg.NoVerify && !activeLeaseNodes[n.NodeID] {
				// Semantic verification is disabled in pool config and no external verifier holds a lease.
			} else {
				hasActive = true
			}
		}
		if !snap.Graph.Paused && !n.Paused && n.State == model.StateReady {
			hasClaimableReady = true
		}

		switch n.State {
		case model.StateFailed, model.StateNeedsReplan:
			failedNodes = append(failedNodes, fmt.Sprintf("%s(%s)", n.NodeID, n.State))
		case model.StateAwaitingHuman, model.StateBlocked, model.StateStale, model.StateDraft:
			blockedNodes = append(blockedNodes, fmt.Sprintf("%s(%s)", n.NodeID, n.State))
		default:
			if !n.State.IsTerminal() && (n.Paused || snap.Graph.Paused) {
				blockedNodes = append(blockedNodes, fmt.Sprintf("%s(PAUSED)", n.NodeID))
			}
		}
	}

	if allTerminal {
		return PoolStatusDone, nil
	}
	if !hasActive && !hasClaimableReady {
		sort.Strings(failedNodes)
		sort.Strings(blockedNodes)
		var reasons []string
		if snap.Graph.Paused {
			reasons = append(reasons, "graph is paused")
		}
		if len(failedNodes) > 0 {
			reasons = append(reasons, "failed/replan="+strings.Join(failedNodes, ","))
		}
		if len(blockedNodes) > 0 {
			reasons = append(reasons, "blocked="+strings.Join(blockedNodes, ","))
		}
		if len(reasons) == 0 {
			reasons = append(reasons, "no active or ready nodes remaining")
		}
		return PoolStatusStalled, fmt.Errorf("graph %q stalled: %s", p.cfg.GraphID, strings.Join(reasons, "; "))
	}
	return "", nil
}

func (p *Pool) finalize(ctx context.Context, snap *model.GraphSnapshot, status string, start time.Time, runErr error) (*PoolSummary, error) {
	summary := buildPoolSummary(p.cfg.GraphID, snap, status, time.Since(start))

	if status == PoolStatusDone && p.cfg.ApplyOnSuccess {
		applyCtx := ctx
		if applyCtx.Err() != nil {
			var cancel context.CancelFunc
			applyCtx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
		}
		res, err := p.api.GitApply(applyCtx, p.cfg.GraphID, "")
		if err != nil {
			return summary, fmt.Errorf("graph %q completed but git apply failed: %w", p.cfg.GraphID, err)
		}
		if branch, ok := res["branch"].(string); ok {
			summary.AppliedBranch = branch
		}
	}

	return summary, runErr
}

func buildPoolSummary(graphID string, snap *model.GraphSnapshot, status string, elapsed time.Duration) *PoolSummary {
	summary := &PoolSummary{
		GraphID:     graphID,
		Status:      status,
		DurationSec: elapsed.Seconds(),
	}
	if snap == nil {
		return summary
	}

	summary.TotalNodes = len(snap.Nodes)
	summary.Utilization = snap.Utilization

	for _, n := range snap.Nodes {
		switch n.State {
		case model.StateDone:
			summary.DoneNodes++
		case model.StateFailed, model.StateNeedsReplan:
			summary.FailedNodes = append(summary.FailedNodes, n.NodeID)
		case model.StateAwaitingHuman, model.StateBlocked, model.StateStale, model.StateDraft:
			summary.BlockedNodes = append(summary.BlockedNodes, n.NodeID)
		default:
			if !n.State.IsTerminal() && (n.Paused || snap.Graph.Paused) {
				summary.BlockedNodes = append(summary.BlockedNodes, n.NodeID)
			}
		}
	}
	sort.Strings(summary.FailedNodes)
	sort.Strings(summary.BlockedNodes)
	return summary
}

// extractWorkDemands inspects the graph snapshot and returns the distinct (role, tier)
// pairs currently needed to advance READY and VERIFYING nodes, along with the union of
// required capabilities for each pair.
func extractWorkDemands(snap *model.GraphSnapshot, noVerify bool) []workDemand {
	if snap == nil || snap.Graph.Paused {
		return nil
	}

	type key struct {
		role model.LeaseRole
		tier model.Tier
	}
	capsByKey := make(map[key]map[string]struct{})

	add := func(role model.LeaseRole, tier model.Tier, caps []string) {
		if !tier.Valid() {
			tier = model.TierStandard
		}
		k := key{role: role, tier: tier}
		set, ok := capsByKey[k]
		if !ok {
			set = make(map[string]struct{})
			capsByKey[k] = set
		}
		for _, c := range caps {
			if c != "" {
				set[c] = struct{}{}
			}
		}
	}

	for _, n := range snap.Nodes {
		if n.Paused {
			continue
		}
		switch n.State {
		case model.StateReady:
			if n.Kind == model.NodeKindGate {
				continue
			}
			if n.Kind == model.NodeKindMerge && n.LastError == nil {
				continue
			}
			tier := n.EffectiveMinTier
			if !tier.Valid() {
				tier = n.Contract.Execution.MinTier
			}
			add(model.LeaseRoleExecutor, tier, n.Contract.Execution.RequiredCapabilities)

		case model.StateVerifying:
			if noVerify {
				continue
			}
			sem := n.Contract.Verification.Semantic
			if sem == nil || !sem.Required {
				continue
			}
			tier := sem.MinTier
			if !tier.Valid() {
				tier = model.TierStandard
			}
			add(model.LeaseRoleVerifier, tier, sem.VerifierCapabilities)
		}
	}

	out := make([]workDemand, 0, len(capsByKey))
	for k, set := range capsByKey {
		caps := make([]string, 0, len(set))
		for c := range set {
			caps = append(caps, c)
		}
		sort.Strings(caps)
		out = append(out, workDemand{
			Role: k.role,
			Tier: k.tier,
			Caps: caps,
		})
	}

	// Deterministic ordering: verifiers first (to unblock downstream nodes), then by tier rank.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Role != out[j].Role {
			return out[i].Role == model.LeaseRoleVerifier
		}
		return out[i].Tier.Rank() < out[j].Tier.Rank()
	})
	return out
}

func loadPlanFile(path string) (*model.PlanSpec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read plan file %q: %w", path, err)
	}
	trimmed := bytes.TrimSpace(data)
	var plan model.PlanSpec
	if len(trimmed) > 0 && trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, &plan); err != nil {
			return nil, fmt.Errorf("parse JSON plan %q: %w", path, err)
		}
	} else {
		if err := yaml.Unmarshal(trimmed, &plan); err != nil {
			return nil, fmt.Errorf("parse YAML plan %q: %w", path, err)
		}
	}
	return &plan, nil
}

func (p *Pool) logf(format string, args ...any) {
	if p.cfg.LogWriter != nil {
		_, _ = fmt.Fprintf(p.cfg.LogWriter, format, args...)
	}
}
