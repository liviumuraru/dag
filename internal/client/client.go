package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

// DaemonInfo is written to .dag/daemon.json by `dag serve` for zero-config CLI/MCP discovery.
type DaemonInfo struct {
	Addr  string `json:"addr"`
	PID   int    `json:"pid"`
	Token string `json:"token,omitempty"`
}

// Client communicates with a running `dag serve` daemon over HTTP.
type Client struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

func New(baseURL, token string) *Client {
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		Token:   token,
		HTTP:    &http.Client{Timeout: 0}, // per-request ctx controls timeout (important for long-poll --wait)
	}
}

// Discover looks for an active daemon via explicit addr, DAG_ADDR, or .dag/daemon.json and verifies /healthz.
func Discover(ctx context.Context, dataDir, explicitAddr, explicitToken string) *Client {
	addr := explicitAddr
	token := explicitToken
	if addr == "" {
		addr = os.Getenv("DAG_ADDR")
	}
	if token == "" {
		token = os.Getenv("DAG_TOKEN")
	}
	if addr == "" && dataDir != "" {
		if raw, err := os.ReadFile(filepath.Join(dataDir, "daemon.json")); err == nil {
			var info DaemonInfo
			if json.Unmarshal(raw, &info) == nil && info.Addr != "" {
				addr = info.Addr
				if token == "" {
					token = info.Token
				}
			}
		}
	}
	if addr == "" {
		return nil
	}
	c := New(addr, token)
	hctx, cancel := context.WithTimeout(ctx, 800*time.Millisecond)
	defer cancel()
	if err := c.Health(hctx); err != nil {
		return nil
	}
	return c
}

func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz returned %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) doJSON(ctx context.Context, method, endpoint string, body any, headers map[string]string, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+endpoint, reader)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return &model.NoWorkError{Message: "no matching work available"}
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return decodeError(resp.StatusCode, raw)
	}
	if out != nil && len(raw) > 0 {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func decodeError(status int, raw []byte) error {
	var env struct {
		Code           string        `json:"code"`
		Error          string        `json:"error"`
		Message        string        `json:"message"`
		LeaseID        string        `json:"lease_id"`
		CurrentVersion int64         `json:"current_version"`
		MissingEvents  []model.Event `json:"missing_events"`
	}
	_ = json.Unmarshal(raw, &env)
	msg := env.Error
	if msg == "" {
		msg = env.Message
	}
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	switch {
	case env.Code == "LEASE_REVOKED":
		return &model.LeaseRevokedError{LeaseID: env.LeaseID, Message: msg}
	case status == http.StatusConflict || env.Code == "OCC_CONFLICT" || env.Code == "NODE_ACTIVE":
		return &model.ConflictError{
			Code:           env.Code,
			Message:        msg,
			CurrentVersion: env.CurrentVersion,
			MissingEvents:  env.MissingEvents,
		}
	case status == http.StatusBadRequest || env.Code == "VALIDATION_ERROR":
		return &model.ValidationError{Message: msg}
	case status == http.StatusNotFound || env.Code == "NOT_FOUND":
		return &model.NotFoundError{Message: msg}
	default:
		return fmt.Errorf("http %d: %s", status, msg)
	}
}

func (c *Client) ListGraphs(ctx context.Context) ([]model.Graph, error) {
	var out struct {
		Graphs []model.Graph `json:"graphs"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/v1/graphs", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Graphs, nil
}

func (c *Client) GetGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	var snap model.GraphSnapshot
	if err := c.doJSON(ctx, http.MethodGet, "/v1/graphs/"+url.PathEscape(graphID), nil, nil, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (c *Client) ListGraphVersions(ctx context.Context, graphID string) ([]model.GraphVersionSummary, error) {
	var out struct {
		GraphID        string                      `json:"graph_id"`
		CurrentVersion int64                       `json:"current_version"`
		Versions       []model.GraphVersionSummary `json:"versions"`
	}
	ep := "/v1/graphs/" + url.PathEscape(graphID) + "/versions"
	if err := c.doJSON(ctx, http.MethodGet, ep, nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Versions, nil
}

func (c *Client) GetGraphVersion(ctx context.Context, graphID string, version int64) (*model.GraphSnapshot, error) {
	var snap model.GraphSnapshot
	ep := fmt.Sprintf("/v1/graphs/%s/versions/%d", url.PathEscape(graphID), version)
	if err := c.doJSON(ctx, http.MethodGet, ep, nil, nil, &snap); err != nil {
		return nil, err
	}
	return &snap, nil
}

func (c *Client) RestoreGraphVersion(ctx context.Context, graphID string, version int64, actorID string, expectedVersion int64, onActive model.OnActivePolicy) (*model.MutateResult, error) {
	var res model.MutateResult
	headers := map[string]string{}
	if actorID != "" {
		headers["X-Dag-Actor"] = actorID
	}
	req := model.RestoreVersionRequest{
		ExpectedVersion: expectedVersion,
		OnActive:        onActive,
	}
	ep := fmt.Sprintf("/v1/graphs/%s/versions/%d/restore", url.PathEscape(graphID), version)
	if err := c.doJSON(ctx, http.MethodPost, ep, req, headers, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) ApplyPlan(ctx context.Context, graphID, repoRoot, actorID string, plan model.PlanSpec) (*model.MutateResult, error) {
	body := map[string]any{
		"repo_root": repoRoot,
		"actor_id":  actorID,
		"plan":      plan,
	}
	var res model.MutateResult
	if err := c.doJSON(ctx, http.MethodPost, "/v1/graphs/"+url.PathEscape(graphID)+"/plan", body, nil, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Mutate(ctx context.Context, graphID, actorID string, req model.MutateRequest) (*model.MutateResult, error) {
	var res model.MutateResult
	headers := map[string]string{}
	if actorID != "" {
		headers["X-Dag-Actor"] = actorID
	}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/graphs/"+url.PathEscape(graphID)+"/mutate", req, headers, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

func (c *Client) Claim(ctx context.Context, req router.ClaimRequest, wait time.Duration) (*router.ClaimResponse, error) {
	ep := "/v1/leases/claim"
	if wait > 0 {
		ep += "?wait=" + url.QueryEscape(wait.String())
	}
	var resp router.ClaimResponse
	if err := c.doJSON(ctx, http.MethodPost, ep, req, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) Heartbeat(ctx context.Context, leaseID string, token int64, extendSec int) (*model.Lease, error) {
	var l model.Lease
	body := map[string]any{"fencing_token": token, "extend_sec": extendSec}
	if err := c.doJSON(ctx, http.MethodPost, "/v1/leases/"+url.PathEscape(leaseID)+"/heartbeat", body, nil, &l); err != nil {
		return nil, err
	}
	return &l, nil
}

func (c *Client) Submit(ctx context.Context, req router.SubmitRequest) (*router.SubmitResponse, error) {
	var resp router.SubmitResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/leases/"+url.PathEscape(req.LeaseID)+"/submit", req, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) VerifyReport(ctx context.Context, nodeID string, req router.VerifyReportRequest) (*router.SubmitResponse, error) {
	if nodeID == "" {
		nodeID = "_"
	}
	var resp router.SubmitResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/nodes/"+url.PathEscape(nodeID)+"/verify-report", req, nil, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *Client) FailLease(ctx context.Context, req router.FailRequest) (*model.Node, error) {
	var n model.Node
	if err := c.doJSON(ctx, http.MethodPost, "/v1/leases/"+url.PathEscape(req.LeaseID)+"/fail", req, nil, &n); err != nil {
		return nil, err
	}
	return &n, nil
}

func (c *Client) GetArtifact(ctx context.Context, hash string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/artifacts/"+url.PathEscape(hash), nil)
	if err != nil {
		return nil, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, decodeError(resp.StatusCode, raw)
	}
	return raw, nil
}

func (c *Client) GitApply(ctx context.Context, graphID, branch string) (map[string]any, error) {
	var out map[string]any
	err := c.doJSON(ctx, http.MethodPost, "/v1/graphs/"+url.PathEscape(graphID)+"/git-apply", map[string]any{"branch": branch}, nil, &out)
	return out, err
}

func (c *Client) ListNodeOutputs(ctx context.Context, graphID, nodeID string) ([]model.NodeOutput, error) {
	var out struct {
		Outputs []model.NodeOutput `json:"outputs"`
	}
	ep := "/v1/graphs/" + url.PathEscape(graphID) + "/nodes/" + url.PathEscape(nodeID) + "/outputs"
	if err := c.doJSON(ctx, http.MethodGet, ep, nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Outputs, nil
}

func (c *Client) AttachNodeOutput(ctx context.Context, graphID, nodeID string, payload map[string]any) (*model.NodeOutput, error) {
	var saved model.NodeOutput
	ep := "/v1/graphs/" + url.PathEscape(graphID) + "/nodes/" + url.PathEscape(nodeID) + "/outputs"
	if err := c.doJSON(ctx, http.MethodPost, ep, payload, nil, &saved); err != nil {
		return nil, err
	}
	return &saved, nil
}

func (c *Client) PostLog(ctx context.Context, graphID, nodeID string, payload map[string]any) error {
	ep := "/v1/graphs/" + url.PathEscape(graphID) + "/nodes/" + url.PathEscape(nodeID) + "/logs"
	return c.doJSON(ctx, http.MethodPost, ep, payload, nil, nil)
}

func (c *Client) GetConfig(ctx context.Context) (*config.Config, error) {
	var cfg config.Config
	if err := c.doJSON(ctx, http.MethodGet, "/v1/config", nil, nil, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Client) PutConfig(ctx context.Context, cfg *config.Config) (*config.Config, error) {
	var out config.Config
	if err := c.doJSON(ctx, http.MethodPut, "/v1/config", cfg, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (c *Client) GetNodeDiff(ctx context.Context, graphID, nodeID string) (map[string]any, error) {
	var out map[string]any
	ep := "/v1/graphs/" + url.PathEscape(graphID) + "/nodes/" + url.PathEscape(nodeID) + "/diff"
	if err := c.doJSON(ctx, http.MethodGet, ep, nil, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}
