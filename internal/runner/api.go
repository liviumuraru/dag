package runner

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
)

// API abstracts both the remote HTTP daemon (*client.Client) and direct in-process
// SQLite execution (*engine.Engine + *router.Router) for the headless runner.
type API interface {
	ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error)
	GetGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error)
	Claim(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error)
	Heartbeat(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error)
	Submit(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error)
	VerifyReport(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error)
	FailLease(ctx context.Context, req router.FailRequest) (*model.Node, error)
	GetArtifact(ctx context.Context, hash string) ([]byte, error)
	PostLog(ctx context.Context, graphID, nodeID, leaseID, stream, text string) error
	GitApply(ctx context.Context, graphID, branch string) (map[string]any, error)
}

type clientAPI struct {
	c *client.Client
}

// NewClientAPI wraps a remote HTTP *client.Client as an API implementation.
func NewClientAPI(c *client.Client) API {
	return &clientAPI{c: c}
}

func (a *clientAPI) ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error) {
	return a.c.ApplyPlan(ctx, graphID, repoRoot, actorID, plan)
}

func (a *clientAPI) GetGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	return a.c.GetGraph(ctx, graphID)
}

func (a *clientAPI) Claim(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
	return a.c.Claim(ctx, req, wait)
}

func (a *clientAPI) Heartbeat(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error) {
	return a.c.Heartbeat(ctx, leaseID, token, extendSec)
}

func (a *clientAPI) Submit(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error) {
	return a.c.Submit(ctx, req)
}

func (a *clientAPI) VerifyReport(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error) {
	return a.c.VerifyReport(ctx, nodeID, req)
}

func (a *clientAPI) FailLease(ctx context.Context, req router.FailRequest) (*model.Node, error) {
	return a.c.FailLease(ctx, req)
}

func (a *clientAPI) GetArtifact(ctx context.Context, hash string) ([]byte, error) {
	return a.c.GetArtifact(ctx, hash)
}

func (a *clientAPI) PostLog(ctx context.Context, graphID, nodeID, leaseID, stream, text string) error {
	payload := map[string]any{
		"lease_id":  leaseID,
		"stream":    stream,
		"text":      text,
		"timestamp": time.Now().Unix(),
	}
	return a.c.PostLog(ctx, graphID, nodeID, payload)
}

func (a *clientAPI) GitApply(ctx context.Context, graphID, branch string) (map[string]any, error) {
	return a.c.GitApply(ctx, graphID, branch)
}

const localClaimPollInterval = 250 * time.Millisecond

type localAPI struct {
	eng *engine.Engine
	rtr *router.Router
}

// NewLocalAPI wraps an in-process *engine.Engine and *router.Router as an API implementation.
func NewLocalAPI(eng *engine.Engine, rtr *router.Router) API {
	return &localAPI{eng: eng, rtr: rtr}
}

func (a *localAPI) ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error) {
	return a.eng.ApplyPlan(ctx, graphID, repoRoot, actorID, plan)
}

func (a *localAPI) GetGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	return a.eng.GetSnapshot(ctx, graphID)
}

func (a *localAPI) Claim(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
	deadline := time.Now().Add(wait)
	for {
		resp, err := a.rtr.Claim(ctx, req)
		if err == nil {
			return resp, nil
		}
		var noWork *model.NoWorkError
		if !errors.As(err, &noWork) || wait <= 0 {
			return nil, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, err
		}
		sleepDur := min(remaining, localClaimPollInterval)
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (a *localAPI) Heartbeat(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error) {
	return a.rtr.Heartbeat(ctx, leaseID, token, extendSec)
}

func (a *localAPI) Submit(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error) {
	return a.rtr.Submit(ctx, req)
}

func (a *localAPI) VerifyReport(ctx context.Context, _ string, req router.VerifyReportRequest) (*router.SubmitResponse, error) {
	return a.rtr.SubmitVerifyReport(ctx, req)
}

func (a *localAPI) FailLease(ctx context.Context, req router.FailRequest) (*model.Node, error) {
	return a.rtr.FailLease(ctx, req)
}

func (a *localAPI) GetArtifact(_ context.Context, hash string) ([]byte, error) {
	if a.eng == nil || a.eng.BlobStore == nil {
		return nil, model.NewValidationError("artifact store is not configured")
	}
	return a.eng.BlobStore.GetBytes(hash)
}

func (a *localAPI) PostLog(ctx context.Context, graphID, nodeID, leaseID, stream, text string) error {
	_, err := a.eng.AppendNodeLogOutput(ctx, graphID, nodeID, leaseID, stream, text, time.Now().Unix())
	return err
}

func (a *localAPI) GitApply(ctx context.Context, graphID, branch string) (map[string]any, error) {
	if branch == "" {
		branch = fmt.Sprintf("dag-out/%s", graphID)
	}
	var g *model.Graph
	err := a.eng.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		g, err = tx.GetGraph(ctx, graphID)
		return err
	})
	if err != nil {
		return nil, err
	}
	if g.RepoRoot == "" {
		return nil, model.NewValidationError("graph %q has no repo_root configured", graphID)
	}
	if a.eng.GitWS == nil {
		return nil, model.NewValidationError("git workspace manager is not configured")
	}
	out, err := a.eng.GitWS.ApplyOutputRef(ctx, g.RepoRoot, branch)
	if err != nil {
		return nil, model.NewValidationError("%v", err)
	}
	return map[string]any{"branch": branch, "output": out}, nil
}
