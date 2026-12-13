package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/mcp"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/ui"
	"gopkg.in/yaml.v3"
)

// Server exposes the HTTP REST API, WebSocket delta stream, Streamable HTTP/SSE MCP endpoint, and embedded Angular UI.
type Server struct {
	Engine    *engine.Engine
	Router    *router.Router
	Hub       *Hub
	MCP       *mcp.Server
	AuthToken string
	ServeUI   bool
	mux       *http.ServeMux
	upgrader  websocket.Upgrader
}

func New(eng *engine.Engine, rtr *router.Router, authToken string, serveUI bool) *Server {
	hub := NewHub()
	eng.Subscribe(hub.BroadcastEvent)

	mcpSrv := mcp.NewServer(&mcp.Backend{
		Engine:  eng,
		Router:  rtr,
		DataDir: eng.DataDir,
	})
	eng.Subscribe(mcpSrv.NotifyEvent)

	s := &Server{
		Engine:    eng,
		Router:    rtr,
		Hub:       hub,
		MCP:       mcpSrv,
		AuthToken: authToken,
		ServeUI:   serveUI,
		mux:       http.NewServeMux(),
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
	s.registerRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Local-first CORS headers so Angular dev server or external clients can talk cleanly
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Dag-Actor, Mcp-Session-Id, Accept")
		w.Header().Set("Access-Control-Expose-Headers", "Mcp-Session-Id")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		// Optional shared bearer token for non-loopback binds (skip healthz and static UI assets)
		if s.AuthToken != "" && (strings.HasPrefix(r.URL.Path, "/v1/") || r.URL.Path == "/mcp" || strings.HasPrefix(r.URL.Path, "/mcp/")) {
			auth := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			qToken := r.URL.Query().Get("token")
			if auth != s.AuthToken && qToken != s.AuthToken {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
				return
			}
		}

		s.mux.ServeHTTP(w, r)
	})
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})

	// Graphs & Plans & Mutations & Versions
	s.mux.HandleFunc("POST /v1/graphs", s.handleCreateGraph)
	s.mux.HandleFunc("GET /v1/graphs", s.handleListGraphs)
	s.mux.HandleFunc("GET /v1/graphs/{id}", s.handleGetGraph)
	s.mux.HandleFunc("GET /v1/graphs/{id}/versions", s.handleListGraphVersions)
	s.mux.HandleFunc("GET /v1/graphs/{id}/versions/{version}", s.handleGetGraphVersion)
	s.mux.HandleFunc("POST /v1/graphs/{id}/versions/{version}/restore", s.handleRestoreGraphVersion)
	s.mux.HandleFunc("POST /v1/graphs/{id}/plan", s.handleApplyPlan)
	s.mux.HandleFunc("POST /v1/graphs/{id}/mutate", s.handleMutate)
	s.mux.HandleFunc("GET /v1/graphs/{id}/stream", s.handleWSStream)
	s.mux.HandleFunc("GET /v1/graphs/{id}/nodes/{nodeId}/diff", s.handleNodeDiff)
	s.mux.HandleFunc("POST /v1/graphs/{id}/nodes/{nodeId}/logs", s.handlePostLog)
	s.mux.HandleFunc("GET /v1/graphs/{id}/nodes/{nodeId}/outputs", s.handleListNodeOutputs)
	s.mux.HandleFunc("POST /v1/graphs/{id}/nodes/{nodeId}/outputs", s.handleAttachNodeOutput)
	s.mux.HandleFunc("POST /v1/graphs/{id}/git-apply", s.handleGitApply)

	// Workers & Config
	s.mux.HandleFunc("POST /v1/workers/register", s.handleRegisterWorker)
	s.mux.HandleFunc("GET /v1/workers", s.handleListWorkers)
	s.mux.HandleFunc("GET /v1/config", s.handleGetConfig)
	s.mux.HandleFunc("PUT /v1/config", s.handlePutConfig)

	// Leases
	s.mux.HandleFunc("POST /v1/leases/claim", s.handleClaim)
	s.mux.HandleFunc("POST /v1/leases/{id}/heartbeat", s.handleHeartbeat)
	s.mux.HandleFunc("POST /v1/leases/{id}/submit", s.handleSubmit)
	s.mux.HandleFunc("POST /v1/leases/{id}/fail", s.handleFail)

	// Artifacts
	s.mux.HandleFunc("GET /v1/artifacts/{hash}", s.handleGetArtifact)
	s.mux.HandleFunc("POST /v1/artifacts", s.handleUploadArtifact)

	// Verifier & Human Gate convenience routes
	s.mux.HandleFunc("POST /v1/nodes/{id}/verify-report", s.handleVerifyReport)
	s.mux.HandleFunc("POST /v1/nodes/{id}/human-gate", s.handleHumanGate)

	// Streamable HTTP/SSE MCP endpoint (POST, GET, DELETE; OPTIONS handled by CORS middleware)
	s.mux.Handle("/mcp", s.MCP.Handler())

	// Embedded Angular SPA
	if s.ServeUI {
		if browserFS, err := ui.BrowserFS(); err == nil {
			s.mux.Handle("/", spaHandler(browserFS))
		}
	}
}

func (s *Server) handleCreateGraph(w http.ResponseWriter, r *http.Request) {
	var body struct {
		GraphID    string   `json:"graph_id"`
		Title      string   `json:"title"`
		RepoRoot   string   `json:"repo_root"`
		BaseCommit string   `json:"base_commit"`
		BudgetUSD  *float64 `json:"budget_usd"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, model.NewValidationError("invalid json: %v", err))
		return
	}
	g, err := s.Engine.CreateGraph(r.Context(), body.GraphID, body.Title, body.RepoRoot, body.BaseCommit, body.BudgetUSD)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, g)
}

func (s *Server) handleListGraphs(w http.ResponseWriter, r *http.Request) {
	var graphs []model.Graph
	err := s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
		var err error
		graphs, err = tx.ListGraphs(r.Context())
		return err
	})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"graphs": graphs})
}

func (s *Server) handleGetGraph(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if vStr := strings.TrimSpace(r.URL.Query().Get("version")); vStr != "" {
		ver, err := strconv.ParseInt(vStr, 10, 64)
		if err != nil || ver <= 0 {
			writeErr(w, model.NewValidationError("invalid version %q: must be a positive integer", vStr))
			return
		}
		snap, err := s.Engine.GetVersionSnapshot(r.Context(), id, ver)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, snap)
		return
	}
	snap, err := s.Engine.GetSnapshot(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleListGraphVersions(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	versions, err := s.Engine.ListGraphVersions(r.Context(), id)
	if err != nil {
		writeErr(w, err)
		return
	}
	var currentVersion int64
	for _, v := range versions {
		if v.IsCurrent {
			currentVersion = v.Version
			break
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"graph_id":        id,
		"current_version": currentVersion,
		"versions":        versions,
	})
}

func (s *Server) handleGetGraphVersion(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	vStr := r.PathValue("version")
	ver, err := strconv.ParseInt(vStr, 10, 64)
	if err != nil || ver <= 0 {
		writeErr(w, model.NewValidationError("invalid version %q: must be a positive integer", vStr))
		return
	}
	snap, err := s.Engine.GetVersionSnapshot(r.Context(), id, ver)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (s *Server) handleRestoreGraphVersion(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	vStr := r.PathValue("version")
	ver, err := strconv.ParseInt(vStr, 10, 64)
	if err != nil || ver <= 0 {
		writeErr(w, model.NewValidationError("invalid version %q: must be a positive integer", vStr))
		return
	}
	var req model.RestoreVersionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid restore json: %v", err))
		return
	}
	actor := r.Header.Get("X-Dag-Actor")
	if actor == "" {
		actor = "api"
	}
	res, err := s.Engine.RestoreGraphVersion(r.Context(), id, ver, actor, req.ExpectedVersion, req.OnActive)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleApplyPlan(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	raw, err := io.ReadAll(io.LimitReader(r.Body, 10<<20))
	if err != nil {
		writeErr(w, model.NewValidationError("read plan body: %v", err))
		return
	}
	var wrapper struct {
		RepoRoot string          `json:"repo_root" yaml:"repo_root"`
		ActorID  string          `json:"actor_id" yaml:"actor_id"`
		Plan     *model.PlanSpec `json:"plan" yaml:"plan"`
	}
	var plan model.PlanSpec
	repoRoot := r.URL.Query().Get("repo_root")
	actorID := r.URL.Query().Get("actor_id")

	// Accept either raw YAML/JSON PlanSpec or wrapped { repo_root, actor_id, plan }
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.Contains(ct, "yaml") || strings.Contains(ct, "yml") {
		if err := yaml.Unmarshal(raw, &plan); err != nil {
			writeErr(w, model.NewValidationError("invalid yaml plan: %v", err))
			return
		}
	} else {
		if err := json.Unmarshal(raw, &wrapper); err == nil && wrapper.Plan != nil {
			plan = *wrapper.Plan
			if wrapper.RepoRoot != "" {
				repoRoot = wrapper.RepoRoot
			}
			if wrapper.ActorID != "" {
				actorID = wrapper.ActorID
			}
		} else if err := yaml.Unmarshal(raw, &plan); err != nil {
			writeErr(w, model.NewValidationError("invalid plan payload: %v", err))
			return
		}
	}

	res, err := s.Engine.ApplyPlan(r.Context(), id, repoRoot, actorID, plan)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleMutate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req model.MutateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid mutate json: %v", err))
		return
	}
	actor := r.Header.Get("X-Dag-Actor")
	if actor == "" {
		actor = "api"
	}
	res, err := s.Engine.Mutate(r.Context(), id, actor, req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	var worker model.Worker
	if err := json.NewDecoder(r.Body).Decode(&worker); err != nil {
		writeErr(w, model.NewValidationError("invalid worker json: %v", err))
		return
	}
	saved, err := s.Router.RegisterWorker(r.Context(), worker)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.Router.ListWorkers(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	cfg, err := config.Load(s.Engine.DataDir)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (s *Server) handlePutConfig(w http.ResponseWriter, r *http.Request) {
	var cfg config.Config
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		writeErr(w, model.NewValidationError("invalid config json: %v", err))
		return
	}
	if err := config.Save(s.Engine.DataDir, &cfg); err != nil {
		writeErr(w, err)
		return
	}
	reloaded, err := config.Load(s.Engine.DataDir)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.Router.ShadowRates = reloaded.ToShadowRates()
	writeJSON(w, http.StatusOK, reloaded)
}

func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	var req router.ClaimRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid claim json: %v", err))
		return
	}

	var waitDur time.Duration
	if waitStr := r.URL.Query().Get("wait"); waitStr != "" {
		if d, err := time.ParseDuration(waitStr); err == nil && d > 0 {
			waitDur = d
		} else if secs, err := strconv.Atoi(waitStr); err == nil && secs > 0 {
			waitDur = time.Duration(secs) * time.Second
		}
	}

	deadline := time.Now().Add(waitDur)
	for {
		resp, err := s.Router.Claim(r.Context(), req)
		if err == nil {
			writeJSON(w, http.StatusOK, resp)
			return
		}
		var noWork *model.NoWorkError
		if !errors.As(err, &noWork) || waitDur <= 0 || time.Now().After(deadline) {
			writeErr(w, err)
			return
		}
		// Wait for either an event wakeup, a short retry tick (for tier/cross-model grace windows), or deadline
		remaining := time.Until(deadline)
		if remaining <= 0 {
			writeErr(w, err)
			return
		}
		tick := min(remaining, 1*time.Second)
		timer := time.NewTimer(tick)
		wake := s.Hub.WakeSignal()
		select {
		case <-r.Context().Done():
			timer.Stop()
			return
		case <-wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	leaseID := r.PathValue("id")
	var body struct {
		FencingToken int64 `json:"fencing_token"`
		ExtendSec    int   `json:"extend_sec"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, model.NewValidationError("invalid heartbeat json: %v", err))
		return
	}
	l, err := s.Router.Heartbeat(r.Context(), leaseID, body.FencingToken, body.ExtendSec)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, l)
}

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	leaseID := r.PathValue("id")
	var req router.SubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid submit json: %v", err))
		return
	}
	req.LeaseID = leaseID
	resp, err := s.Router.Submit(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleFail(w http.ResponseWriter, r *http.Request) {
	leaseID := r.PathValue("id")
	var req router.FailRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid fail json: %v", err))
		return
	}
	req.LeaseID = leaseID
	node, err := s.Router.FailLease(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, node)
}

func (s *Server) handleVerifyReport(w http.ResponseWriter, r *http.Request) {
	var req router.VerifyReportRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, model.NewValidationError("invalid verify-report json: %v", err))
		return
	}
	resp, err := s.Router.SubmitVerifyReport(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHumanGate(w http.ResponseWriter, r *http.Request) {
	nodeID := r.PathValue("id")
	var body struct {
		GraphID         string `json:"graph_id"`
		ExpectedVersion int64  `json:"expected_version"`
		Approve         bool   `json:"approve"`
		Reason          string `json:"reason"`
		ActorID         string `json:"actor_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, model.NewValidationError("invalid human-gate json: %v", err))
		return
	}
	if body.GraphID == "" {
		writeErr(w, model.NewValidationError("graph_id is required"))
		return
	}
	// If expected_version omitted (0), fetch current version for convenience
	if body.ExpectedVersion == 0 {
		snap, err := s.Engine.GetSnapshot(r.Context(), body.GraphID)
		if err != nil {
			writeErr(w, err)
			return
		}
		body.ExpectedVersion = snap.Graph.Version
	}
	op := model.OpRejectGate
	if body.Approve {
		op = model.OpApproveGate
	}
	actor := body.ActorID
	if actor == "" {
		actor = "human:ui"
	}
	res, err := s.Engine.Mutate(r.Context(), body.GraphID, actor, model.MutateRequest{
		ExpectedVersion: body.ExpectedVersion,
		Operations:      []model.MutationOp{{Op: op, NodeID: nodeID, Reason: body.Reason}},
	})
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetArtifact(w http.ResponseWriter, r *http.Request) {
	hash := r.PathValue("hash")
	if r.URL.Query().Get("meta") == "1" {
		var art *model.Artifact
		err := s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
			var err error
			art, err = tx.GetArtifactByHash(r.Context(), hash)
			return err
		})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, art)
		return
	}

	data, err := s.Engine.BlobStore.GetBytes(hash)
	if err != nil {
		// Check if it's a git_tree metadata artifact
		var art *model.Artifact
		_ = s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
			art, _ = tx.GetArtifactByHash(r.Context(), hash)
			return nil
		})
		if art != nil {
			writeJSON(w, http.StatusOK, art)
			return
		}
		writeErr(w, &model.NotFoundError{Message: fmt.Sprintf("artifact %q not found", hash)})
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("X-Dag-Artifact-Hash", hash)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleUploadArtifact(w http.ResponseWriter, r *http.Request) {
	// Optional fencing check via headers/query if lease_id & fencing_token provided
	leaseID := r.Header.Get("X-Dag-Lease-ID")
	if leaseID == "" {
		leaseID = r.URL.Query().Get("lease_id")
	}
	if leaseID != "" {
		tokenStr := r.Header.Get("X-Dag-Fencing-Token")
		if tokenStr == "" {
			tokenStr = r.URL.Query().Get("fencing_token")
		}
		token, _ := strconv.ParseInt(tokenStr, 10, 64)
		err := s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
			l, err := tx.GetLease(r.Context(), leaseID)
			if err != nil {
				return err
			}
			n, err := tx.GetNode(r.Context(), l.GraphID, l.NodeID)
			if err != nil {
				return err
			}
			if l.Status != model.LeaseStatusActive || l.FencingToken != token || n.FencingToken != token {
				return &model.LeaseRevokedError{LeaseID: leaseID, Message: "fencing token invalid for artifact upload"}
			}
			return nil
		})
		if err != nil {
			writeErr(w, err)
			return
		}
	}

	data, err := io.ReadAll(io.LimitReader(r.Body, 50<<20))
	if err != nil {
		writeErr(w, model.NewValidationError("read artifact body: %v", err))
		return
	}
	hash, uri, size, err := s.Engine.BlobStore.PutBytes(data)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"artifact_id": hash,
		"storage_uri": uri,
		"size":        size,
	})
}

func (s *Server) handleNodeDiff(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	nodeID := r.PathValue("nodeId")

	var g *model.Graph
	var arts []model.Artifact
	var leases []model.Lease
	err := s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
		var err error
		g, err = tx.GetGraph(r.Context(), graphID)
		if err != nil {
			return err
		}
		arts, err = tx.ListNodeArtifacts(r.Context(), graphID, nodeID)
		if err != nil {
			return err
		}
		leases, err = tx.ListNodeLeases(r.Context(), graphID, nodeID)
		return err
	})
	if err != nil {
		writeErr(w, err)
		return
	}

	diffText := ""
	baseSHA := ""
	commitSHA := ""
	if g.RepoRoot != "" && s.Engine.GitWS != nil {
		for _, a := range arts {
			if a.ArtifactType == model.ArtifactTypeGitTree && a.GitBaseSHA() != "" && a.GitCommitSHA() != "" {
				baseSHA = a.GitBaseSHA()
				commitSHA = a.GitCommitSHA()
				if d, err := s.Engine.GitWS.DiffPatch(r.Context(), g.RepoRoot, baseSHA, commitSHA); err == nil {
					diffText = d
				}
				break
			}
		}
		// Fallback to live dirty worktree diff if active
		if diffText == "" {
			for _, l := range leases {
				if l.Status == model.LeaseStatusActive && l.WorktreePath != "" {
					if d, err := s.Engine.GitWS.CaptureDirtyDiff(r.Context(), l.WorktreePath, l.BaseCommit); err == nil {
						diffText = d
						baseSHA = l.BaseCommit
					}
					break
				}
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"graph_id":   graphID,
		"node_id":    nodeID,
		"base_sha":   baseSHA,
		"commit_sha": commitSHA,
		"diff":       diffText,
	})
}

func (s *Server) handlePostLog(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	nodeID := r.PathValue("nodeId")
	var chunk LogChunk
	if err := json.NewDecoder(r.Body).Decode(&chunk); err != nil {
		writeErr(w, model.NewValidationError("invalid log json: %v", err))
		return
	}
	chunk.GraphID = graphID
	chunk.NodeID = nodeID
	if chunk.Timestamp == 0 {
		chunk.Timestamp = time.Now().Unix()
	}
	s.Hub.BroadcastLog(chunk)
	resp := map[string]any{"ok": true}
	if saved, err := s.Engine.AppendNodeLogOutput(r.Context(), graphID, nodeID, chunk.LeaseID, chunk.Stream, chunk.Text, chunk.Timestamp); err == nil && saved != nil {
		resp["output"] = saved
	}
	writeJSON(w, http.StatusAccepted, resp)
}

func (s *Server) handleListNodeOutputs(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	nodeID := r.PathValue("nodeId")
	outputs, err := s.Engine.ListNodeOutputs(r.Context(), graphID, nodeID)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"graph_id": graphID,
		"node_id":  nodeID,
		"outputs":  outputs,
	})
}

func (s *Server) handleAttachNodeOutput(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	nodeID := r.PathValue("nodeId")
	var body struct {
		Attempt      int             `json:"attempt"`
		Role         model.LeaseRole `json:"role"`
		WorkerID     string          `json:"worker_id"`
		Summary      string          `json:"summary"`
		Text         string          `json:"text"`
		AgentOutput  string          `json:"agent_output"`
		ArtifactHash string          `json:"artifact_hash"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, model.NewValidationError("invalid node output json: %v", err))
		return
	}
	content := body.Text
	if content == "" {
		content = body.AgentOutput
	}
	if content == "" && body.ArtifactHash == "" {
		writeErr(w, model.NewValidationError("either text/agent_output or artifact_hash is required"))
		return
	}
	saved, err := s.Engine.AttachNodeOutput(r.Context(), graphID, nodeID, body.Attempt, body.Role, body.WorkerID, body.Summary, []byte(content), body.ArtifactHash)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, saved)
}

func (s *Server) handleGitApply(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	var body struct {
		Branch string `json:"branch"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	if body.Branch == "" {
		body.Branch = fmt.Sprintf("dag-out/%s", graphID)
	}
	var g *model.Graph
	err := s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
		var err error
		g, err = tx.GetGraph(r.Context(), graphID)
		return err
	})
	if err != nil {
		writeErr(w, err)
		return
	}
	if g.RepoRoot == "" {
		writeErr(w, model.NewValidationError("graph %q has no repo_root configured", graphID))
		return
	}
	out, err := s.Engine.GitWS.ApplyOutputRef(r.Context(), g.RepoRoot, body.Branch)
	if err != nil {
		writeErr(w, model.NewValidationError("%v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"branch": body.Branch, "output": out})
}

func (s *Server) handleWSStream(w http.ResponseWriter, r *http.Request) {
	graphID := r.PathValue("id")
	afterSeq, _ := strconv.ParseInt(r.URL.Query().Get("after_seq"), 10, 64)

	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	client := s.Hub.Register(graphID, conn)
	defer func() {
		s.Hub.Unregister(client)
		_ = conn.Close()
	}()

	// Initial sync: push full snapshot if after_seq == 0, else replay missed events > after_seq
	if afterSeq <= 0 {
		snap, err := s.Engine.GetSnapshot(r.Context(), graphID)
		if err != nil {
			_ = conn.WriteJSON(map[string]any{"type": "error", "error": err.Error()})
			return
		}
		if err := conn.WriteJSON(WSFrame{Type: "snapshot", Snapshot: snap}); err != nil {
			return
		}
	} else {
		var missed []model.Event
		_ = s.Engine.Store.WithRead(r.Context(), func(tx store.ReadTx) error {
			var err error
			missed, err = tx.ListEventsAfter(r.Context(), graphID, afterSeq)
			return err
		})
		for i := range missed {
			ev := missed[i]
			if err := conn.WriteJSON(WSFrame{Type: "event", Event: &ev}); err != nil {
				return
			}
		}
	}

	// Reader goroutine to detect client disconnect & handle pings
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	pingTicker := time.NewTicker(25 * time.Second)
	defer pingTicker.Stop()

	for {
		select {
		case <-done:
			return
		case msg, ok := <-client.send:
			if !ok {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
				return
			}
		case <-pingTicker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func spaHandler(browserFS fs.FS) http.Handler {
	fileServer := http.FileServer(http.FS(browserFS))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if p == "" {
			p = "index.html"
		}
		if f, err := browserFS.Open(p); err == nil {
			_ = f.Close()
			fileServer.ServeHTTP(w, r)
			return
		}
		// SPA fallback -> index.html
		indexBytes, err := fs.ReadFile(browserFS, "index.html")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(indexBytes)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	var vErr *model.ValidationError
	if errors.As(err, &vErr) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"code": "VALIDATION_ERROR", "error": vErr.Message})
		return
	}
	var cErr *model.ConflictError
	if errors.As(err, &cErr) {
		writeJSON(w, http.StatusConflict, cErr)
		return
	}
	var lErr *model.LeaseRevokedError
	if errors.As(err, &lErr) {
		writeJSON(w, http.StatusConflict, map[string]any{"code": "LEASE_REVOKED", "lease_id": lErr.LeaseID, "error": lErr.Message})
		return
	}
	var nfErr *model.NotFoundError
	if errors.As(err, &nfErr) {
		writeJSON(w, http.StatusNotFound, map[string]any{"code": "NOT_FOUND", "error": nfErr.Message})
		return
	}
	var nwErr *model.NoWorkError
	if errors.As(err, &nwErr) {
		writeJSON(w, http.StatusNoContent, nil)
		return
	}
	writeJSON(w, http.StatusInternalServerError, map[string]any{"code": "INTERNAL_ERROR", "error": err.Error()})
}

// ListenAndServe starts the HTTP server with graceful shutdown on ctx cancellation.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	httpSrv := &http.Server{
		Addr:    addr,
		Handler: s.Handler(),
	}
	errCh := make(chan error, 1)
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return httpSrv.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}
