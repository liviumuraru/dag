package mcp

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/liviumuraru/dag/internal/model"
)

const (
	rpcErrInvalidParams    = -32602
	rpcErrResourceNotFound = -32002
	rpcErrInternal         = -32603
)

func resourceTemplates() []map[string]any {
	return []map[string]any{
		{
			"uriTemplate": "dag://graphs",
			"name":        "DAG Graphs",
			"description": "List of all DAG workflow graphs",
			"mimeType":    "application/json",
		},
		{
			"uriTemplate": "dag://graphs/{graph_id}",
			"name":        "DAG Graph Snapshot",
			"description": "Full GraphSnapshot for a graph (nodes, edges, active leases, artifacts, workers, utilization)",
			"mimeType":    "application/json",
		},
		{
			"uriTemplate": "dag://graphs/{graph_id}/versions",
			"name":        "DAG Graph Versions",
			"description": "List of OCC version summaries for a graph",
			"mimeType":    "application/json",
		},
		{
			"uriTemplate": "dag://graphs/{graph_id}/versions/{version}",
			"name":        "DAG Historical Graph Snapshot",
			"description": "Immutable historical GraphSnapshot at a specific OCC version",
			"mimeType":    "application/json",
		},
		{
			"uriTemplate": "dag://graphs/{graph_id}/nodes/{node_id}",
			"name":        "DAG Node Detail",
			"description": "Node contract, execution state, artifacts, and attached operator-audit outputs",
			"mimeType":    "application/json",
		},
		{
			"uriTemplate": "dag://artifacts/{hash}",
			"name":        "DAG Artifact Content",
			"description": "Content-addressed artifact bytes or text",
			"mimeType":    "application/octet-stream",
		},
	}
}

func (s *Server) handleResourceTemplatesList(_ context.Context, req rpcRequest) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: map[string]any{
			"resourceTemplates": resourceTemplates(),
		},
	}
}

func (s *Server) handleResourcesList(ctx context.Context, req rpcRequest) rpcResponse {
	resources := []map[string]any{
		{
			"uri":         "dag://graphs",
			"name":        "DAG Graphs",
			"description": "List of all DAG workflow graphs",
			"mimeType":    "application/json",
		},
	}

	graphs, err := s.listGraphs(ctx)
	if err != nil {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrInternal, Message: "list graphs: " + err.Error()},
		}
	}

	for _, g := range graphs {
		graphTitle := g.Title
		if graphTitle == "" {
			graphTitle = g.GraphID
		}
		resources = append(resources, map[string]any{
			"uri":         fmt.Sprintf("dag://graphs/%s", url.PathEscape(g.GraphID)),
			"name":        graphTitle,
			"description": fmt.Sprintf("Full GraphSnapshot for graph %q (v%d)", g.GraphID, g.Version),
			"mimeType":    "application/json",
		})
		if snap, serr := s.getGraph(ctx, g.GraphID); serr == nil && snap != nil {
			for _, n := range snap.Nodes {
				nodeName := n.Contract.Title
				if nodeName == "" {
					nodeName = n.NodeID
				}
				resources = append(resources, map[string]any{
					"uri":         fmt.Sprintf("dag://graphs/%s/nodes/%s", url.PathEscape(g.GraphID), url.PathEscape(n.NodeID)),
					"name":        fmt.Sprintf("%s / %s", g.GraphID, nodeName),
					"description": fmt.Sprintf("Node %q (%s) in graph %q", n.NodeID, n.State, g.GraphID),
					"mimeType":    "application/json",
				})
			}
		}
	}

	return rpcResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: map[string]any{
			"resources": resources,
		},
	}
}

func (s *Server) handleResourcesRead(ctx context.Context, req rpcRequest) rpcResponse {
	var params struct {
		URI string `json:"uri"`
	}
	if len(req.Params) == 0 || json.Unmarshal(req.Params, &params) != nil || strings.TrimSpace(params.URI) == "" {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrInvalidParams, Message: "invalid params: uri is required"},
		}
	}

	uri := strings.TrimSpace(params.URI)
	if !strings.HasPrefix(uri, "dag://") {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("unsupported URI scheme in %q (expected dag://)", uri)},
		}
	}
	rest := strings.TrimPrefix(uri, "dag://")
	if rest == "" || strings.ContainsAny(rest, "?#") || strings.HasSuffix(rest, "/") {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid resource URI %q", uri)},
		}
	}

	rawParts := strings.Split(rest, "/")
	parts := make([]string, len(rawParts))
	for i, seg := range rawParts {
		if seg == "" || seg == "." || seg == ".." {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid path segment in URI %q", uri)},
			}
		}
		unesc, err := url.PathUnescape(seg)
		if err != nil || unesc == "" || unesc == "." || unesc == ".." || strings.ContainsAny(unesc, "/\\") {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid escaped segment in URI %q", uri)},
			}
		}
		parts[i] = unesc
	}

	switch {
	case len(parts) == 1 && parts[0] == "graphs":
		gs, err := s.listGraphs(ctx)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		if gs == nil {
			gs = []model.Graph{}
		}
		return jsonResourceResponse(req.ID, uri, map[string]any{"graphs": gs})

	case len(parts) == 2 && parts[0] == "graphs":
		graphID := parts[1]
		snap, err := s.getGraph(ctx, graphID)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		return jsonResourceResponse(req.ID, uri, snap)

	case len(parts) == 3 && parts[0] == "graphs" && parts[2] == "versions":
		graphID := parts[1]
		versions, err := s.listGraphVersions(ctx, graphID)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		if versions == nil {
			versions = []model.GraphVersionSummary{}
		}
		return jsonResourceResponse(req.ID, uri, map[string]any{
			"graph_id": graphID,
			"versions": versions,
		})

	case len(parts) == 4 && parts[0] == "graphs" && parts[2] == "versions":
		graphID := parts[1]
		ver, err := strconv.ParseInt(parts[3], 10, 64)
		if err != nil || ver <= 0 {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("invalid version %q: must be a positive integer", parts[3])},
			}
		}
		snap, err := s.getGraphVersion(ctx, graphID, ver)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		return jsonResourceResponse(req.ID, uri, snap)

	case len(parts) == 4 && parts[0] == "graphs" && parts[2] == "nodes":
		graphID := parts[1]
		nodeID := parts[3]
		snap, err := s.getGraph(ctx, graphID)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		for _, n := range snap.Nodes {
			if n.NodeID == nodeID {
				nodeArts := make([]model.Artifact, 0)
				for _, art := range snap.Artifacts {
					if art.NodeID == nodeID {
						nodeArts = append(nodeArts, art)
					}
				}
				nodeOutputs, oerr := s.listNodeOutputs(ctx, graphID, nodeID)
				if oerr != nil || nodeOutputs == nil {
					nodeOutputs = make([]model.NodeOutput, 0)
					for _, o := range snap.Outputs {
						if o.NodeID == nodeID {
							nodeOutputs = append(nodeOutputs, o)
						}
					}
				}
				return jsonResourceResponse(req.ID, uri, map[string]any{
					"node":          n,
					"artifacts":     nodeArts,
					"outputs":       nodeOutputs,
					"graph_version": snap.Graph.Version,
				})
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrResourceNotFound, Message: fmt.Sprintf("node %q not found in graph %q", nodeID, graphID)},
		}

	case len(parts) == 2 && parts[0] == "artifacts":
		hash := parts[1]
		raw, err := s.getArtifactBytes(ctx, hash)
		if err != nil {
			return rpcResponse{JSONRPC: "2.0", ID: req.ID, Error: resourceError(err)}
		}
		if utf8.Valid(raw) && !bytes.ContainsRune(raw, 0) {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Result: map[string]any{
					"contents": []map[string]any{{
						"uri":      uri,
						"mimeType": "text/plain",
						"text":     string(raw),
					}},
				},
			}
		}
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"contents": []map[string]any{{
					"uri":      uri,
					"mimeType": "application/octet-stream",
					"blob":     base64.StdEncoding.EncodeToString(raw),
				}},
			},
		}

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: rpcErrInvalidParams, Message: fmt.Sprintf("unknown resource URI %q", uri)},
		}
	}
}

func jsonResourceResponse(id any, uri string, payload any) rpcResponse {
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      id,
			Error:   &rpcError{Code: rpcErrInternal, Message: "marshal resource: " + err.Error()},
		}
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result: map[string]any{
			"contents": []map[string]any{{
				"uri":      uri,
				"mimeType": "application/json",
				"text":     string(b),
			}},
		},
	}
}

func resourceError(err error) *rpcError {
	var nf *model.NotFoundError
	if errors.As(err, &nf) || errors.Is(err, os.ErrNotExist) {
		return &rpcError{Code: rpcErrResourceNotFound, Message: err.Error()}
	}
	var ve *model.ValidationError
	if errors.As(err, &ve) {
		return &rpcError{Code: rpcErrInvalidParams, Message: err.Error()}
	}
	return &rpcError{Code: rpcErrInternal, Message: err.Error()}
}
