package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
	"gopkg.in/yaml.v3"
)

const (
	defaultProtocolVersion = "2025-03-26"
	legacyProtocolVersion  = "2024-11-05"
)

// Backend abstracts HTTP-to-daemon or direct local execution for MCP tools and resources.
type Backend struct {
	Client  *client.Client
	Engine  *engine.Engine
	Router  *router.Router
	DataDir string
}

// Server serves Model Context Protocol (MCP) JSON-RPC 2.0 over stdio and Streamable HTTP/SSE.
type Server struct {
	backend *Backend

	mu           sync.RWMutex
	sessions     map[string]*httpSession
	anonSubs     map[*sseSubscriber]struct{}
	sseKeepalive time.Duration
}

func NewServer(b *Backend) *Server {
	return &Server{
		backend:      b,
		sessions:     make(map[string]*httpSession),
		anonSubs:     make(map[*sseSubscriber]struct{}),
		sseKeepalive: 25 * time.Second,
	}
}

func (s *Server) dataDir() string {
	if s.backend == nil {
		return ""
	}
	if s.backend.DataDir != "" {
		return s.backend.DataDir
	}
	if s.backend.Engine != nil {
		return s.backend.Engine.DataDir
	}
	return ""
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ServeStdio reads line-delimited JSON-RPC 2.0 requests from in and writes responses to out.
func (s *Server) ServeStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	enc := json.NewEncoder(out)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			_ = enc.Encode(rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			continue
		}
		// Notifications have no ID and expect no response.
		if req.ID == nil && strings.HasPrefix(req.Method, "notifications/") {
			continue
		}
		resp := s.handleRequest(ctx, req)
		if req.ID != nil {
			if err := enc.Encode(resp); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

func (s *Server) handleRequest(ctx context.Context, req rpcRequest) rpcResponse {
	switch req.Method {
	case "initialize":
		protoVersion := defaultProtocolVersion
		var initParams struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if len(req.Params) > 0 && json.Unmarshal(req.Params, &initParams) == nil {
			switch initParams.ProtocolVersion {
			case defaultProtocolVersion, legacyProtocolVersion:
				protoVersion = initParams.ProtocolVersion
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": protoVersion,
				"capabilities": map[string]any{
					"tools": map[string]any{},
					"resources": map[string]any{
						"subscribe":   false,
						"listChanged": false,
					},
				},
				"serverInfo": map[string]any{
					"name":    "dag-mcp",
					"version": "0.2.0",
				},
			},
		}
	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}
	case "tools/list":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"tools": toolDefinitions()}}
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: &rpcError{Code: -32602, Message: "invalid params: " + err.Error()}}
		}
		res, isErr := s.callTool(ctx, params.Name, params.Arguments)
		textBytes, _ := json.MarshalIndent(res, "", "  ")
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"content": []map[string]any{{"type": "text", "text": string(textBytes)}},
				"isError": isErr,
			},
		}
	case "resources/list":
		return s.handleResourcesList(ctx, req)
	case "resources/templates/list":
		return s.handleResourceTemplatesList(ctx, req)
	case "resources/read":
		return s.handleResourcesRead(ctx, req)
	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method %q not found", req.Method)},
		}
	}
}

func toolError(err error) (any, bool) {
	out := map[string]any{"error": err.Error()}
	var ce *model.ConflictError
	if errors.As(err, &ce) {
		out["code"] = ce.Code
		out["current_version"] = ce.CurrentVersion
		if len(ce.MissingEvents) > 0 {
			out["missing_events"] = ce.MissingEvents
		}
	}
	var lr *model.LeaseRevokedError
	if errors.As(err, &lr) {
		out["code"] = "LEASE_REVOKED"
		out["lease_id"] = lr.LeaseID
	}
	return out, true
}

func (s *Server) callTool(ctx context.Context, name string, args json.RawMessage) (any, bool) {
	switch name {
	case "dag_status":
		var a struct {
			GraphID string `json:"graph_id"`
			Version int64  `json:"version"`
		}
		if len(args) > 0 {
			if err := json.Unmarshal(args, &a); err != nil {
				return toolError(err)
			}
		}
		if a.GraphID == "" {
			gs, err := s.listGraphs(ctx)
			if err != nil {
				return toolError(err)
			}
			if gs == nil {
				gs = []model.Graph{}
			}
			return map[string]any{"graphs": gs}, false
		}
		if a.Version < 0 {
			return map[string]any{"error": "version must be a positive integer"}, true
		}
		var snap *model.GraphSnapshot
		var err error
		if a.Version > 0 {
			snap, err = s.getGraphVersion(ctx, a.GraphID, a.Version)
		} else {
			snap, err = s.getGraph(ctx, a.GraphID)
		}
		if err != nil {
			return toolError(err)
		}
		return snap, false

	case "dag_inspect":
		var a struct {
			GraphID        string `json:"graph_id"`
			NodeID         string `json:"node_id"`
			Version        int64  `json:"version"`
			IncludeOutputs bool   `json:"include_outputs"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		if a.Version < 0 {
			return map[string]any{"error": "version must be a positive integer"}, true
		}
		var snap *model.GraphSnapshot
		var err error
		if a.Version > 0 {
			snap, err = s.getGraphVersion(ctx, a.GraphID, a.Version)
		} else {
			snap, err = s.getGraph(ctx, a.GraphID)
		}
		if err != nil {
			return toolError(err)
		}
		for _, n := range snap.Nodes {
			if n.NodeID == a.NodeID {
				nodeArts := make([]model.Artifact, 0)
				for _, art := range snap.Artifacts {
					if art.NodeID == a.NodeID {
						nodeArts = append(nodeArts, art)
					}
				}
				res := map[string]any{
					"node":          n,
					"artifacts":     nodeArts,
					"graph_version": snap.Graph.Version,
				}
				if a.IncludeOutputs {
					var nodeOutputs []model.NodeOutput
					if a.Version == 0 {
						if list, lerr := s.listNodeOutputs(ctx, a.GraphID, a.NodeID); lerr == nil {
							nodeOutputs = list
						}
					}
					if nodeOutputs == nil {
						nodeOutputs = make([]model.NodeOutput, 0)
						for _, o := range snap.Outputs {
							if o.NodeID == a.NodeID {
								nodeOutputs = append(nodeOutputs, o)
							}
						}
					}
					res["outputs"] = nodeOutputs
				}
				return res, false
			}
		}
		return map[string]any{"error": fmt.Sprintf("node %q not found", a.NodeID)}, true

	case "dag_claim":
		var a struct {
			GraphID      string          `json:"graph_id"`
			Role         model.LeaseRole `json:"role"`
			WorkerID     string          `json:"worker_id"`
			Model        string          `json:"model"`
			Tier         model.Tier      `json:"tier"`
			Capabilities []string        `json:"capabilities"`
			WaitSec      int             `json:"wait_sec"`
			NodeID       string          `json:"node_id"`
		}
		if len(args) > 0 {
			if err := json.Unmarshal(args, &a); err != nil {
				return toolError(err)
			}
		}
		req := router.ClaimRequest{
			GraphID:      a.GraphID,
			Role:         a.Role,
			WorkerID:     a.WorkerID,
			Runtime:      "mcp",
			Model:        a.Model,
			Tier:         a.Tier,
			Capabilities: a.Capabilities,
			NodeID:       a.NodeID,
		}
		var resp *router.ClaimResponse
		var err error
		if s.backend.Client != nil {
			resp, err = s.backend.Client.Claim(ctx, req, time.Duration(a.WaitSec)*time.Second)
		} else {
			resp, err = s.backend.Router.Claim(ctx, req)
		}
		if err != nil {
			return toolError(err)
		}
		// CRITICAL ISOLATION INVARIANT: ClaimResponse strictly contains contract,
		// declared input_artifacts, workspace, and retry context — never node_outputs.
		return resp, false

	case "dag_heartbeat":
		var a struct {
			LeaseID      string `json:"lease_id"`
			FencingToken int64  `json:"fencing_token"`
			ExtendSec    int    `json:"extend_sec"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		var l *model.Lease
		var err error
		if s.backend.Client != nil {
			l, err = s.backend.Client.Heartbeat(ctx, a.LeaseID, a.FencingToken, a.ExtendSec)
		} else {
			l, err = s.backend.Router.Heartbeat(ctx, a.LeaseID, a.FencingToken, a.ExtendSec)
		}
		if err != nil {
			return toolError(err)
		}
		return l, false

	case "dag_get_artifact":
		var a struct {
			ArtifactID string `json:"artifact_id"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.ArtifactID == "" {
			return map[string]any{"error": "artifact_id is required"}, true
		}
		raw, err := s.getArtifactBytes(ctx, a.ArtifactID)
		if err != nil {
			return toolError(err)
		}
		return map[string]any{"artifact_id": a.ArtifactID, "content": string(raw)}, false

	case "dag_submit":
		var req router.SubmitRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return toolError(err)
		}
		var resp *router.SubmitResponse
		var err error
		if s.backend.Client != nil {
			resp, err = s.backend.Client.Submit(ctx, req)
		} else {
			resp, err = s.backend.Router.Submit(ctx, req)
		}
		if err != nil {
			return toolError(err)
		}
		return resp, false

	case "dag_verify_report":
		var req router.VerifyReportRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return toolError(err)
		}
		var resp *router.SubmitResponse
		var err error
		if s.backend.Client != nil {
			resp, err = s.backend.Client.VerifyReport(ctx, "_", req)
		} else {
			resp, err = s.backend.Router.SubmitVerifyReport(ctx, req)
		}
		if err != nil {
			return toolError(err)
		}
		return resp, false

	case "dag_mutate":
		var a struct {
			GraphID         string               `json:"graph_id"`
			ExpectedVersion int64                `json:"expected_version"`
			OnActive        model.OnActivePolicy `json:"on_active"`
			StrictScopes    bool                 `json:"strict_scopes"`
			Operations      []model.MutationOp   `json:"operations"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		mReq := model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			OnActive:        a.OnActive,
			StrictScopes:    a.StrictScopes,
			Operations:      a.Operations,
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", mReq)
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_fail":
		var req router.FailRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return toolError(err)
		}
		var n *model.Node
		var err error
		if s.backend.Client != nil {
			n, err = s.backend.Client.FailLease(ctx, req)
		} else {
			n, err = s.backend.Router.FailLease(ctx, req)
		}
		if err != nil {
			return toolError(err)
		}
		return n, false

	case "dag_plan_apply":
		var a struct {
			GraphID  string          `json:"graph_id"`
			Plan     json.RawMessage `json:"plan"`
			RepoRoot string          `json:"repo_root"`
			ActorID  string          `json:"actor_id"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		if len(a.Plan) == 0 || string(a.Plan) == "null" {
			return map[string]any{"error": "plan is required"}, true
		}
		var plan model.PlanSpec
		var planYAML string
		if err := json.Unmarshal(a.Plan, &planYAML); err == nil {
			if err := yaml.Unmarshal([]byte(planYAML), &plan); err != nil {
				return map[string]any{"error": "invalid YAML plan: " + err.Error()}, true
			}
		} else {
			if err := json.Unmarshal(a.Plan, &plan); err != nil {
				return map[string]any{"error": "invalid plan object: " + err.Error()}, true
			}
		}
		actor := a.ActorID
		if actor == "" {
			actor = "mcp"
		}
		var res *model.MutateResult
		var err error
		if s.backend.Client != nil {
			res, err = s.backend.Client.ApplyPlan(ctx, a.GraphID, a.RepoRoot, actor, plan)
		} else {
			res, err = s.backend.Engine.ApplyPlan(ctx, a.GraphID, a.RepoRoot, actor, plan)
		}
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_split":
		var a struct {
			GraphID         string               `json:"graph_id"`
			NodeID          string               `json:"node_id"`
			ExpectedVersion int64                `json:"expected_version"`
			SubNodes        []model.Contract     `json:"sub_nodes"`
			InternalEdges   []model.EdgeSpec     `json:"internal_edges"`
			InMap           map[string]string    `json:"in_map"`
			OutMap          map[string]string    `json:"out_map"`
			OnActive        model.OnActivePolicy `json:"on_active"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		if len(a.SubNodes) == 0 {
			return map[string]any{"error": "sub_nodes is required"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			OnActive:        a.OnActive,
			Operations: []model.MutationOp{{
				Op:            model.OpSplitNode,
				NodeID:        a.NodeID,
				SubNodes:      a.SubNodes,
				InternalEdges: a.InternalEdges,
				InMap:         a.InMap,
				OutMap:        a.OutMap,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_invalidate":
		var a struct {
			GraphID         string               `json:"graph_id"`
			NodeID          string               `json:"node_id"`
			ExpectedVersion int64                `json:"expected_version"`
			Reason          string               `json:"reason"`
			OnActive        model.OnActivePolicy `json:"on_active"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			OnActive:        a.OnActive,
			Operations: []model.MutationOp{{
				Op:     model.OpForceInvalidate,
				NodeID: a.NodeID,
				Reason: a.Reason,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_pause":
		var a struct {
			GraphID         string `json:"graph_id"`
			ExpectedVersion int64  `json:"expected_version"`
			NodeID          string `json:"node_id"`
			All             bool   `json:"all"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		if !a.All && a.NodeID == "" {
			return map[string]any{"error": "either node_id or all=true is required"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			Operations: []model.MutationOp{{
				Op:     model.OpPauseSubgraph,
				NodeID: a.NodeID,
				All:    a.All,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_resume":
		var a struct {
			GraphID         string `json:"graph_id"`
			ExpectedVersion int64  `json:"expected_version"`
			NodeID          string `json:"node_id"`
			All             bool   `json:"all"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		if !a.All && a.NodeID == "" {
			return map[string]any{"error": "either node_id or all=true is required"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			Operations: []model.MutationOp{{
				Op:     model.OpResumeSubgraph,
				NodeID: a.NodeID,
				All:    a.All,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_approve":
		var a struct {
			GraphID         string `json:"graph_id"`
			NodeID          string `json:"node_id"`
			ExpectedVersion int64  `json:"expected_version"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			Operations: []model.MutationOp{{
				Op:     model.OpApproveGate,
				NodeID: a.NodeID,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_reject":
		var a struct {
			GraphID         string `json:"graph_id"`
			NodeID          string `json:"node_id"`
			ExpectedVersion int64  `json:"expected_version"`
			Reason          string `json:"reason"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		if a.ExpectedVersion <= 0 {
			return map[string]any{"error": "expected_version is required and must be positive"}, true
		}
		res, err := s.mutate(ctx, a.GraphID, "mcp", model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			Operations: []model.MutationOp{{
				Op:     model.OpRejectGate,
				NodeID: a.NodeID,
				Reason: a.Reason,
			}},
		})
		if err != nil {
			return toolError(err)
		}
		return res, false

	case "dag_git_apply":
		var a struct {
			GraphID string `json:"graph_id"`
			Branch  string `json:"branch"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		branch := a.Branch
		if branch == "" {
			branch = fmt.Sprintf("dag-out/%s", a.GraphID)
		}
		if s.backend.Client != nil {
			res, err := s.backend.Client.GitApply(ctx, a.GraphID, branch)
			if err != nil {
				return toolError(err)
			}
			return res, false
		}
		var g *model.Graph
		err := s.backend.Engine.Store.WithRead(ctx, func(tx store.ReadTx) error {
			var err error
			g, err = tx.GetGraph(ctx, a.GraphID)
			return err
		})
		if err != nil {
			return toolError(err)
		}
		if g.RepoRoot == "" {
			return map[string]any{"error": fmt.Sprintf("graph %q has no repo_root configured", a.GraphID)}, true
		}
		if s.backend.Engine.GitWS == nil {
			return map[string]any{"error": "git workspace manager unavailable"}, true
		}
		out, err := s.backend.Engine.GitWS.ApplyOutputRef(ctx, g.RepoRoot, branch)
		if err != nil {
			return toolError(err)
		}
		return map[string]any{"branch": branch, "output": out}, false

	case "dag_outputs":
		var a struct {
			GraphID      string          `json:"graph_id"`
			NodeID       string          `json:"node_id"`
			Action       string          `json:"action"`
			Attempt      int             `json:"attempt"`
			Role         model.LeaseRole `json:"role"`
			WorkerID     string          `json:"worker_id"`
			Summary      string          `json:"summary"`
			Text         string          `json:"text"`
			ArtifactHash string          `json:"artifact_hash"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" || a.NodeID == "" {
			return map[string]any{"error": "graph_id and node_id are required"}, true
		}
		action := strings.ToLower(strings.TrimSpace(a.Action))
		if action == "" {
			action = "list"
		}
		switch action {
		case "list":
			outputs, err := s.listNodeOutputs(ctx, a.GraphID, a.NodeID)
			if err != nil {
				return toolError(err)
			}
			if outputs == nil {
				outputs = []model.NodeOutput{}
			}
			return map[string]any{
				"graph_id": a.GraphID,
				"node_id":  a.NodeID,
				"outputs":  outputs,
			}, false
		case "get":
			outputs, err := s.listNodeOutputs(ctx, a.GraphID, a.NodeID)
			if err != nil {
				return toolError(err)
			}
			var chosen *model.NodeOutput
			for i := range outputs {
				o := outputs[i]
				if a.Attempt > 0 && o.Attempt != a.Attempt {
					continue
				}
				if a.Role != "" && o.Role != a.Role {
					continue
				}
				chosen = &o
				break
			}
			if chosen == nil {
				return map[string]any{"error": fmt.Sprintf("no matching output found for node %q", a.NodeID)}, true
			}
			raw, err := s.getArtifactBytes(ctx, chosen.ArtifactID)
			if err != nil {
				return toolError(err)
			}
			return map[string]any{
				"output":  chosen,
				"content": string(raw),
			}, false
		case "attach":
			if a.Text == "" && a.ArtifactHash == "" {
				return map[string]any{"error": "either text or artifact_hash is required for attach"}, true
			}
			saved, err := s.attachNodeOutput(ctx, a.GraphID, a.NodeID, a.Attempt, a.Role, a.WorkerID, a.Summary, a.Text, a.ArtifactHash)
			if err != nil {
				return toolError(err)
			}
			return saved, false
		default:
			return map[string]any{"error": fmt.Sprintf("invalid dag_outputs action %q (expected list, get, or attach)", a.Action)}, true
		}

	case "dag_versions":
		var a struct {
			GraphID         string               `json:"graph_id"`
			Action          string               `json:"action"`
			Version         int64                `json:"version"`
			ExpectedVersion int64                `json:"expected_version"`
			OnActive        model.OnActivePolicy `json:"on_active"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return toolError(err)
		}
		if a.GraphID == "" {
			return map[string]any{"error": "graph_id is required"}, true
		}
		action := strings.ToLower(strings.TrimSpace(a.Action))
		if action == "" {
			action = "list"
		}
		switch action {
		case "list":
			versions, err := s.listGraphVersions(ctx, a.GraphID)
			if err != nil {
				return toolError(err)
			}
			if versions == nil {
				versions = []model.GraphVersionSummary{}
			}
			var currentVersion int64
			for _, v := range versions {
				if v.IsCurrent {
					currentVersion = v.Version
					break
				}
			}
			return map[string]any{
				"graph_id":        a.GraphID,
				"current_version": currentVersion,
				"versions":        versions,
			}, false
		case "get":
			if a.Version <= 0 {
				return map[string]any{"error": "version must be a positive integer"}, true
			}
			snap, err := s.getGraphVersion(ctx, a.GraphID, a.Version)
			if err != nil {
				return toolError(err)
			}
			return snap, false
		case "restore":
			if a.Version <= 0 {
				return map[string]any{"error": "version must be a positive integer"}, true
			}
			if a.ExpectedVersion <= 0 {
				return map[string]any{"error": "expected_version is required and must be positive"}, true
			}
			res, err := s.restoreGraphVersion(ctx, a.GraphID, a.Version, "mcp", a.ExpectedVersion, a.OnActive)
			if err != nil {
				return toolError(err)
			}
			return res, false
		default:
			return map[string]any{"error": fmt.Sprintf("invalid dag_versions action %q (expected list, get, or restore)", a.Action)}, true
		}

	case "dag_config":
		var a struct {
			Action     string                      `json:"action"`
			TierAgents map[string]config.TierAgent `json:"tier_agents"`
			ServePort  *int                        `json:"serve_port"`
		}
		if len(args) > 0 {
			if err := json.Unmarshal(args, &a); err != nil {
				return toolError(err)
			}
		}
		action := strings.ToLower(strings.TrimSpace(a.Action))
		if action == "" {
			action = "get"
		}
		switch action {
		case "get":
			cfg, err := s.getConfig(ctx)
			if err != nil {
				return toolError(err)
			}
			return cfg, false
		case "set":
			cfg, err := s.getConfig(ctx)
			if err != nil {
				return toolError(err)
			}
			if cfg.TierAgents == nil {
				cfg.TierAgents = make(map[string]config.TierAgent)
			}
			if a.ServePort != nil {
				if *a.ServePort < 0 || *a.ServePort > 65535 {
					return map[string]any{"error": fmt.Sprintf("serve_port %d out of range (0..65535)", *a.ServePort)}, true
				}
				cfg.ServePort = *a.ServePort
			}
			for tier, upd := range a.TierAgents {
				cur := cfg.TierAgents[tier]
				if upd.Runtime != "" {
					cur.Runtime = upd.Runtime
				}
				if upd.Model != "" {
					cur.Model = upd.Model
				}
				if upd.ShadowUSDPerRun > 0 {
					cur.ShadowUSDPerRun = upd.ShadowUSDPerRun
				}
				cfg.TierAgents[tier] = cur
			}
			saved, err := s.saveConfig(ctx, cfg)
			if err != nil {
				return toolError(err)
			}
			return saved, false
		default:
			return map[string]any{"error": fmt.Sprintf("invalid dag_config action %q (expected get or set)", a.Action)}, true
		}

	default:
		return map[string]any{"error": fmt.Sprintf("unknown tool %q", name)}, true
	}
}

func (s *Server) listGraphs(ctx context.Context) ([]model.Graph, error) {
	if s.backend.Client != nil {
		return s.backend.Client.ListGraphs(ctx)
	}
	var graphs []model.Graph
	err := s.backend.Engine.Store.WithRead(ctx, func(tx store.ReadTx) error {
		var err error
		graphs, err = tx.ListGraphs(ctx)
		return err
	})
	return graphs, err
}

func (s *Server) getGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	if s.backend.Client != nil {
		return s.backend.Client.GetGraph(ctx, graphID)
	}
	return s.backend.Engine.GetSnapshot(ctx, graphID)
}

func (s *Server) getGraphVersion(ctx context.Context, graphID string, version int64) (*model.GraphSnapshot, error) {
	if s.backend.Client != nil {
		return s.backend.Client.GetGraphVersion(ctx, graphID, version)
	}
	return s.backend.Engine.GetVersionSnapshot(ctx, graphID, version)
}

func (s *Server) listGraphVersions(ctx context.Context, graphID string) ([]model.GraphVersionSummary, error) {
	if s.backend.Client != nil {
		return s.backend.Client.ListGraphVersions(ctx, graphID)
	}
	return s.backend.Engine.ListGraphVersions(ctx, graphID)
}

func (s *Server) restoreGraphVersion(ctx context.Context, graphID string, version int64, actorID string, expectedVersion int64, onActive model.OnActivePolicy) (*model.MutateResult, error) {
	if s.backend.Client != nil {
		return s.backend.Client.RestoreGraphVersion(ctx, graphID, version, actorID, expectedVersion, onActive)
	}
	return s.backend.Engine.RestoreGraphVersion(ctx, graphID, version, actorID, expectedVersion, onActive)
}

func (s *Server) mutate(ctx context.Context, graphID, actorID string, req model.MutateRequest) (*model.MutateResult, error) {
	if s.backend.Client != nil {
		return s.backend.Client.Mutate(ctx, graphID, actorID, req)
	}
	return s.backend.Engine.Mutate(ctx, graphID, actorID, req)
}

func (s *Server) getArtifactBytes(ctx context.Context, hash string) ([]byte, error) {
	if s.backend.Client != nil {
		return s.backend.Client.GetArtifact(ctx, hash)
	}
	raw, err := s.backend.Engine.BlobStore.GetBytes(hash)
	if err == nil {
		return raw, nil
	}
	// Fallback to git_tree metadata artifact stored in SQLite (matching server.handleGetArtifact).
	var art *model.Artifact
	_ = s.backend.Engine.Store.WithRead(ctx, func(tx store.ReadTx) error {
		art, _ = tx.GetArtifactByHash(ctx, hash)
		return nil
	})
	if art != nil {
		return json.Marshal(art)
	}
	return nil, &model.NotFoundError{Message: fmt.Sprintf("artifact %q not found", hash)}
}

func (s *Server) listNodeOutputs(ctx context.Context, graphID, nodeID string) ([]model.NodeOutput, error) {
	if s.backend.Client != nil {
		return s.backend.Client.ListNodeOutputs(ctx, graphID, nodeID)
	}
	return s.backend.Engine.ListNodeOutputs(ctx, graphID, nodeID)
}

func (s *Server) attachNodeOutput(ctx context.Context, graphID, nodeID string, attempt int, role model.LeaseRole, workerID, summary, text, artifactHash string) (*model.NodeOutput, error) {
	if s.backend.Client != nil {
		payload := map[string]any{}
		if attempt > 0 {
			payload["attempt"] = attempt
		}
		if role != "" {
			payload["role"] = role
		}
		if workerID != "" {
			payload["worker_id"] = workerID
		}
		if summary != "" {
			payload["summary"] = summary
		}
		if text != "" {
			payload["text"] = text
		}
		if artifactHash != "" {
			payload["artifact_hash"] = artifactHash
		}
		return s.backend.Client.AttachNodeOutput(ctx, graphID, nodeID, payload)
	}
	return s.backend.Engine.AttachNodeOutput(ctx, graphID, nodeID, attempt, role, workerID, summary, []byte(text), artifactHash)
}

func (s *Server) getConfig(ctx context.Context) (*config.Config, error) {
	if s.backend.Client != nil {
		return s.backend.Client.GetConfig(ctx)
	}
	return config.Load(s.dataDir())
}

func (s *Server) saveConfig(ctx context.Context, cfg *config.Config) (*config.Config, error) {
	if s.backend.Client != nil {
		return s.backend.Client.PutConfig(ctx, cfg)
	}
	dir := s.dataDir()
	if dir == "" {
		return nil, model.NewValidationError("data_dir is not configured")
	}
	if err := config.Save(dir, cfg); err != nil {
		return nil, err
	}
	reloaded, err := config.Load(dir)
	if err != nil {
		return nil, err
	}
	if s.backend.Router != nil {
		s.backend.Router.ShadowRates = reloaded.ToShadowRates()
	}
	return reloaded, nil
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "dag_status",
			"description": "Get full status snapshot of a DAG graph (or list all graphs if graph_id is omitted), with optional historical version inspection.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"graph_id": map[string]any{"type": "string", "description": "Graph ID to inspect; omit to list all graphs."},
					"version":  map[string]any{"type": "integer", "description": "Optional historical version number to inspect."},
				},
			},
		},
		{
			"name":        "dag_inspect",
			"description": "Inspect a specific node's contract, state, artifacts, last error report, and optionally attached agent outputs.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id"},
				"properties": map[string]any{
					"graph_id":        map[string]any{"type": "string"},
					"node_id":         map[string]any{"type": "string"},
					"version":         map[string]any{"type": "integer", "description": "Optional historical version number."},
					"include_outputs": map[string]any{"type": "boolean", "description": "Include attached operator-audit node outputs."},
				},
			},
		},
		{
			"name":        "dag_claim",
			"description": "Atomically claim the highest-scoring eligible node lease for an executor or verifier agent.",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"graph_id":     map[string]any{"type": "string"},
					"role":         map[string]any{"type": "string", "enum": []string{"executor", "verifier"}},
					"worker_id":    map[string]any{"type": "string"},
					"model":        map[string]any{"type": "string"},
					"tier":         map[string]any{"type": "string", "enum": []string{"fast", "standard", "frontier"}},
					"capabilities": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
					"wait_sec":     map[string]any{"type": "integer"},
					"node_id":      map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_heartbeat",
			"description": "Extend an active lease TTL using its fencing token.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"lease_id", "fencing_token"},
				"properties": map[string]any{
					"lease_id":      map[string]any{"type": "string"},
					"fencing_token": map[string]any{"type": "integer"},
					"extend_sec":    map[string]any{"type": "integer"},
				},
			},
		},
		{
			"name":        "dag_get_artifact",
			"description": "Fetch the contents of a content-addressed artifact by its SHA-256 artifact_id.",
			"inputSchema": map[string]any{
				"type":       "object",
				"required":   []string{"artifact_id"},
				"properties": map[string]any{"artifact_id": map[string]any{"type": "string"}},
			},
		},
		{
			"name":        "dag_submit",
			"description": "Submit artifacts and/or commit worktree for an active executor lease and trigger deterministic verification gates.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"lease_id", "fencing_token"},
				"properties": map[string]any{
					"lease_id":                   map[string]any{"type": "string"},
					"fencing_token":              map[string]any{"type": "integer"},
					"commit_worktree":            map[string]any{"type": "boolean"},
					"commit_message":             map[string]any{"type": "string"},
					"artifacts":                  map[string]any{"type": "array"},
					"input_tokens":               map[string]any{"type": "integer"},
					"output_tokens":              map[string]any{"type": "integer"},
					"cost_usd":                   map[string]any{"type": "number"},
					"agent_output":               map[string]any{"type": "string"},
					"agent_output_artifact_hash": map[string]any{"type": "string"},
					"agent_output_summary":       map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_verify_report",
			"description": "Submit a structured semantic verification pass/fail report for a verifier lease.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"lease_id", "fencing_token", "report"},
				"properties": map[string]any{
					"lease_id":                   map[string]any{"type": "string"},
					"fencing_token":              map[string]any{"type": "integer"},
					"report":                     map[string]any{"type": "object"},
					"cost_usd":                   map[string]any{"type": "number"},
					"agent_output":               map[string]any{"type": "string"},
					"agent_output_artifact_hash": map[string]any{"type": "string"},
					"agent_output_summary":       map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_mutate",
			"description": "Atomically mutate a live graph with optimistic concurrency control (expected_version).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "expected_version", "operations"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"on_active":        map[string]any{"type": "string", "enum": []string{"PREEMPT", "DRAIN_THEN_RECONCILE", "REJECT"}},
					"strict_scopes":    map[string]any{"type": "boolean"},
					"operations":       map[string]any{"type": "array"},
				},
			},
		},
		{
			"name":        "dag_fail",
			"description": "Report a task failure (e.g. blocked_by_spec to immediately trigger orchestrator replan).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"lease_id", "fencing_token", "reason"},
				"properties": map[string]any{
					"lease_id":      map[string]any{"type": "string"},
					"fencing_token": map[string]any{"type": "integer"},
					"class":         map[string]any{"type": "string", "enum": []string{"INFRA_OR_TIMEOUT", "GATE_FAILED", "BLOCKED_BY_SPEC"}},
					"reason":        map[string]any{"type": "string"},
					"detail":        map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_plan_apply",
			"description": "Apply a declarative DAG PlanSpec (JSON object or YAML string) to create or reconcile a graph.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "plan"},
				"properties": map[string]any{
					"graph_id":  map[string]any{"type": "string"},
					"plan":      map[string]any{"description": "PlanSpec as a JSON object or YAML string."},
					"repo_root": map[string]any{"type": "string"},
					"actor_id":  map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_split",
			"description": "Atomically split a node into sub-nodes with optimistic concurrency control (SPLIT_NODE).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id", "expected_version", "sub_nodes"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"node_id":          map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"sub_nodes":        map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
					"internal_edges":   map[string]any{"type": "array", "items": map[string]any{"type": "object"}},
					"in_map":           map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
					"out_map":          map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
					"on_active":        map[string]any{"type": "string", "enum": []string{"PREEMPT", "DRAIN_THEN_RECONCILE", "REJECT"}},
				},
			},
		},
		{
			"name":        "dag_invalidate",
			"description": "Atomically force-invalidate a node and propagate staleness downstream with OCC (FORCE_INVALIDATE).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id", "expected_version"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"node_id":          map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"reason":           map[string]any{"type": "string"},
					"on_active":        map[string]any{"type": "string", "enum": []string{"PREEMPT", "DRAIN_THEN_RECONCILE", "REJECT"}},
				},
			},
		},
		{
			"name":        "dag_pause",
			"description": "Atomically pause a node subgraph or the entire graph with OCC (PAUSE_SUBGRAPH).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "expected_version"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"node_id":          map[string]any{"type": "string"},
					"all":              map[string]any{"type": "boolean"},
				},
			},
		},
		{
			"name":        "dag_resume",
			"description": "Atomically resume a paused node subgraph or the entire graph with OCC (RESUME_SUBGRAPH).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "expected_version"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"node_id":          map[string]any{"type": "string"},
					"all":              map[string]any{"type": "boolean"},
				},
			},
		},
		{
			"name":        "dag_approve",
			"description": "Atomically approve a node waiting at a human gate with OCC (APPROVE_GATE).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id", "expected_version"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"node_id":          map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
				},
			},
		},
		{
			"name":        "dag_reject",
			"description": "Atomically reject a node waiting at a human gate with OCC (REJECT_GATE).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id", "expected_version"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"node_id":          map[string]any{"type": "string"},
					"expected_version": map[string]any{"type": "integer"},
					"reason":           map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_git_apply",
			"description": "Apply a verified dag-out/<graph_id> branch to the repository HEAD.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id"},
				"properties": map[string]any{
					"graph_id": map[string]any{"type": "string"},
					"branch":   map[string]any{"type": "string", "description": "Optional branch ref; defaults to dag-out/<graph_id>."},
				},
			},
		},
		{
			"name":        "dag_outputs",
			"description": "List, read, or attach isolated operator-audit agent outputs for a node (never forwarded into dag_claim).",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id"},
				"properties": map[string]any{
					"graph_id":      map[string]any{"type": "string"},
					"node_id":       map[string]any{"type": "string"},
					"action":        map[string]any{"type": "string", "enum": []string{"list", "get", "attach"}},
					"attempt":       map[string]any{"type": "integer"},
					"role":          map[string]any{"type": "string", "enum": []string{"executor", "verifier"}},
					"worker_id":     map[string]any{"type": "string"},
					"summary":       map[string]any{"type": "string"},
					"text":          map[string]any{"type": "string"},
					"artifact_hash": map[string]any{"type": "string"},
				},
			},
		},
		{
			"name":        "dag_versions",
			"description": "List graph OCC versions, inspect a historical version snapshot, or restore a target version as v(N+1) with OCC.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id"},
				"properties": map[string]any{
					"graph_id":         map[string]any{"type": "string"},
					"action":           map[string]any{"type": "string", "enum": []string{"list", "get", "restore"}},
					"version":          map[string]any{"type": "integer"},
					"expected_version": map[string]any{"type": "integer"},
					"on_active":        map[string]any{"type": "string", "enum": []string{"PREEMPT", "DRAIN_THEN_RECONCILE", "REJECT"}},
				},
			},
		},
		{
			"name":        "dag_config",
			"description": "Read or update .dag/config.json tier model defaults, shadow USD rates, and serve_port (default 7474).",
			"inputSchema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"action":      map[string]any{"type": "string", "enum": []string{"get", "set"}},
					"serve_port":  map[string]any{"type": "integer", "description": "Default TCP port for dag serve (1..65535, 0 resets to 7474)."},
					"tier_agents": map[string]any{"type": "object", "description": "Map of tier (fast|standard|frontier) to {runtime, model, shadow_usd_per_run}."},
				},
			},
		},
	}
}
