package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

// Backend abstracts HTTP-to-daemon or direct local execution for MCP tools.
type Backend struct {
	Client *client.Client
	Engine *engine.Engine
	Router *router.Router
}

// Server serves Model Context Protocol (MCP) JSON-RPC 2.0 over stdio.
type Server struct {
	backend *Backend
}

func NewServer(b *Backend) *Server {
	return &Server{backend: b}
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
		// Notifications have no ID and expect no response
		if req.ID == nil && req.Method == "notifications/initialized" {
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
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo": map[string]any{
					"name":    "dag-mcp",
					"version": "0.1.0",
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
	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: fmt.Sprintf("method %q not found", req.Method)},
		}
	}
}

func (s *Server) callTool(ctx context.Context, name string, args json.RawMessage) (any, bool) {
	switch name {
	case "dag_status":
		var a struct {
			GraphID string `json:"graph_id"`
		}
		_ = json.Unmarshal(args, &a)
		if a.GraphID == "" {
			// List graphs
			if s.backend.Client != nil {
				gs, err := s.backend.Client.ListGraphs(ctx)
				if err != nil {
					return map[string]any{"error": err.Error()}, true
				}
				return map[string]any{"graphs": gs}, false
			}
		}
		snap, err := s.getGraph(ctx, a.GraphID)
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return snap, false

	case "dag_inspect":
		var a struct {
			GraphID string `json:"graph_id"`
			NodeID  string `json:"node_id"`
		}
		_ = json.Unmarshal(args, &a)
		snap, err := s.getGraph(ctx, a.GraphID)
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		for _, n := range snap.Nodes {
			if n.NodeID == a.NodeID {
				var nodeArts []model.Artifact
				for _, art := range snap.Artifacts {
					if art.NodeID == a.NodeID {
						nodeArts = append(nodeArts, art)
					}
				}
				return map[string]any{"node": n, "artifacts": nodeArts, "graph_version": snap.Graph.Version}, false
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
		_ = json.Unmarshal(args, &a)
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
			return map[string]any{"error": err.Error()}, true
		}
		return resp, false

	case "dag_heartbeat":
		var a struct {
			LeaseID      string `json:"lease_id"`
			FencingToken int64  `json:"fencing_token"`
			ExtendSec    int    `json:"extend_sec"`
		}
		_ = json.Unmarshal(args, &a)
		var l *model.Lease
		var err error
		if s.backend.Client != nil {
			l, err = s.backend.Client.Heartbeat(ctx, a.LeaseID, a.FencingToken, a.ExtendSec)
		} else {
			l, err = s.backend.Router.Heartbeat(ctx, a.LeaseID, a.FencingToken, a.ExtendSec)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return l, false

	case "dag_get_artifact":
		var a struct {
			ArtifactID string `json:"artifact_id"`
		}
		_ = json.Unmarshal(args, &a)
		var raw []byte
		var err error
		if s.backend.Client != nil {
			raw, err = s.backend.Client.GetArtifact(ctx, a.ArtifactID)
		} else {
			raw, err = s.backend.Engine.BlobStore.GetBytes(a.ArtifactID)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return map[string]any{"artifact_id": a.ArtifactID, "content": string(raw)}, false

	case "dag_submit":
		var req router.SubmitRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		var resp *router.SubmitResponse
		var err error
		if s.backend.Client != nil {
			resp, err = s.backend.Client.Submit(ctx, req)
		} else {
			resp, err = s.backend.Router.Submit(ctx, req)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return resp, false

	case "dag_verify_report":
		var req router.VerifyReportRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		var resp *router.SubmitResponse
		var err error
		if s.backend.Client != nil {
			resp, err = s.backend.Client.VerifyReport(ctx, "_", req)
		} else {
			resp, err = s.backend.Router.SubmitVerifyReport(ctx, req)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return resp, false

	case "dag_mutate":
		var a struct {
			GraphID         string               `json:"graph_id"`
			ExpectedVersion int64                `json:"expected_version"`
			OnActive        model.OnActivePolicy `json:"on_active"`
			Operations      []model.MutationOp   `json:"operations"`
		}
		if err := json.Unmarshal(args, &a); err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		mReq := model.MutateRequest{
			ExpectedVersion: a.ExpectedVersion,
			OnActive:        a.OnActive,
			Operations:      a.Operations,
		}
		var res *model.MutateResult
		var err error
		if s.backend.Client != nil {
			res, err = s.backend.Client.Mutate(ctx, a.GraphID, "mcp", mReq)
		} else {
			res, err = s.backend.Engine.Mutate(ctx, a.GraphID, "mcp", mReq)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return res, false

	case "dag_fail":
		var req router.FailRequest
		if err := json.Unmarshal(args, &req); err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		var n *model.Node
		var err error
		if s.backend.Client != nil {
			n, err = s.backend.Client.FailLease(ctx, req)
		} else {
			n, err = s.backend.Router.FailLease(ctx, req)
		}
		if err != nil {
			return map[string]any{"error": err.Error()}, true
		}
		return n, false

	default:
		return map[string]any{"error": fmt.Sprintf("unknown tool %q", name)}, true
	}
}

func (s *Server) getGraph(ctx context.Context, graphID string) (*model.GraphSnapshot, error) {
	if s.backend.Client != nil {
		return s.backend.Client.GetGraph(ctx, graphID)
	}
	return s.backend.Engine.GetSnapshot(ctx, graphID)
}

func toolDefinitions() []map[string]any {
	return []map[string]any{
		{
			"name":        "dag_status",
			"description": "Get full status snapshot of a DAG graph (nodes, edges, active leases, artifacts, workers, critical path).",
			"inputSchema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"graph_id": map[string]any{"type": "string"}},
			},
		},
		{
			"name":        "dag_inspect",
			"description": "Inspect a specific node's contract, state, artifacts, and last error report.",
			"inputSchema": map[string]any{
				"type":     "object",
				"required": []string{"graph_id", "node_id"},
				"properties": map[string]any{
					"graph_id": map[string]any{"type": "string"},
					"node_id":  map[string]any{"type": "string"},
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
					"lease_id":        map[string]any{"type": "string"},
					"fencing_token":   map[string]any{"type": "integer"},
					"commit_worktree": map[string]any{"type": "boolean"},
					"artifacts":       map[string]any{"type": "array"},
					"cost_usd":        map[string]any{"type": "number"},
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
					"lease_id":      map[string]any{"type": "string"},
					"fencing_token": map[string]any{"type": "integer"},
					"report":        map[string]any{"type": "object"},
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
					"reason":        map[string]any{"type": "string"},
					"detail":        map[string]any{"type": "string"},
				},
			},
		},
	}
}
