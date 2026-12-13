package mcp

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/liviumuraru/dag/internal/model"
)

const (
	mcpSessionHeader = "Mcp-Session-Id"
	maxMCPBodyBytes  = 10 << 20 // 10 MiB
)

type sseSubscriber struct {
	ch   chan []byte
	done chan struct{}
}

type httpSession struct {
	id        string
	createdAt time.Time
	closed    bool
	subs      map[*sseSubscriber]struct{}
}

func newSessionID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		// Fallback to monotonic time entropy only if crypto/rand fails.
		return fmt.Sprintf("mcp-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}

func (s *Server) createSession() string {
	id := newSessionID()
	s.mu.Lock()
	if s.sessions == nil {
		s.sessions = make(map[string]*httpSession)
	}
	s.sessions[id] = &httpSession{
		id:        id,
		createdAt: time.Now(),
		subs:      make(map[*sseSubscriber]struct{}),
	}
	s.mu.Unlock()
	return id
}

func (s *Server) hasSession(id string) bool {
	s.mu.RLock()
	sess, ok := s.sessions[id]
	active := ok && !sess.closed
	s.mu.RUnlock()
	return active
}

func (s *Server) deleteSession(id string) bool {
	s.mu.Lock()
	sess, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return false
	}
	delete(s.sessions, id)
	sess.closed = true
	for sub := range sess.subs {
		close(sub.done)
		delete(sess.subs, sub)
	}
	s.mu.Unlock()
	return true
}

func (s *Server) addSubscriber(sessionID string) (*sseSubscriber, bool) {
	sub := &sseSubscriber{
		ch:   make(chan []byte, 64),
		done: make(chan struct{}),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sessionID != "" {
		sess, ok := s.sessions[sessionID]
		if !ok || sess.closed {
			return nil, false
		}
		sess.subs[sub] = struct{}{}
		return sub, true
	}
	if s.anonSubs == nil {
		s.anonSubs = make(map[*sseSubscriber]struct{})
	}
	s.anonSubs[sub] = struct{}{}
	return sub, true
}

func (s *Server) removeSubscriber(sessionID string, sub *sseSubscriber) {
	s.mu.Lock()
	if sessionID != "" {
		if sess, ok := s.sessions[sessionID]; ok {
			delete(sess.subs, sub)
		}
	} else if s.anonSubs != nil {
		delete(s.anonSubs, sub)
	}
	s.mu.Unlock()
}

// NotifyEvent pushes a committed DAG event to all active MCP SSE streams as a
// JSON-RPC 2.0 `notifications/dag/event` notification.
func (s *Server) NotifyEvent(ev model.Event) {
	notif := map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/dag/event",
		"params":  ev,
	}
	payload, err := json.Marshal(notif)
	if err != nil {
		return
	}

	s.mu.RLock()
	for _, sess := range s.sessions {
		if sess.closed {
			continue
		}
		for sub := range sess.subs {
			select {
			case sub.ch <- payload:
			default:
			}
		}
	}
	for sub := range s.anonSubs {
		select {
		case sub.ch <- payload:
		default:
		}
	}
	s.mu.RUnlock()
}

// Handler returns an http.Handler implementing MCP Streamable HTTP (2025-03-26)
// over POST (JSON or SSE), GET (SSE event stream), and DELETE (session teardown).
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			s.handleHTTPPost(w, r)
		case http.MethodGet:
			s.handleHTTPGet(w, r)
		case http.MethodDelete:
			s.handleHTTPDelete(w, r)
		default:
			w.Header().Set("Allow", "GET, POST, DELETE")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

func (s *Server) handleHTTPPost(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxMCPBodyBytes+1))
	if err != nil {
		writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32700, Message: "read body: " + err.Error()},
		})
		return
	}
	if len(raw) > maxMCPBodyBytes {
		writeRPCJSON(w, http.StatusRequestEntityTooLarge, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32600, Message: "request body exceeds 10 MiB limit"},
		})
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32700, Message: "empty JSON-RPC payload"},
		})
		return
	}

	var reqs []rpcRequest
	isBatch := trimmed[0] == '['
	if isBatch {
		if err := json.Unmarshal(trimmed, &reqs); err != nil {
			writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			return
		}
		if len(reqs) == 0 {
			writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32600, Message: "empty JSON-RPC batch"},
			})
			return
		}
	} else {
		var single rpcRequest
		if err := json.Unmarshal(trimmed, &single); err != nil {
			writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
				JSONRPC: "2.0",
				Error:   &rpcError{Code: -32700, Message: "parse error: " + err.Error()},
			})
			return
		}
		reqs = []rpcRequest{single}
	}

	hasInit := false
	for _, req := range reqs {
		if req.Method == "initialize" {
			hasInit = true
			break
		}
	}

	reqSessionID := strings.TrimSpace(r.Header.Get(mcpSessionHeader))
	if !hasInit && reqSessionID != "" && !s.hasSession(reqSessionID) {
		writeRPCJSON(w, http.StatusNotFound, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32001, Message: "unknown or terminated MCP session"},
		})
		return
	}

	var responses []rpcResponse
	for _, req := range reqs {
		if req.ID == nil {
			// JSON-RPC notifications expect no response payload.
			continue
		}
		responses = append(responses, s.handleRequest(r.Context(), req))
	}

	if hasInit {
		sessionID := s.createSession()
		w.Header().Set(mcpSessionHeader, sessionID)
	}

	if len(responses) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	if prefersSSE(r.Header.Get("Accept")) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for _, resp := range responses {
			b, err := json.Marshal(resp)
			if err != nil {
				continue
			}
			_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
			if flusher != nil {
				flusher.Flush()
			}
		}
		return
	}

	if isBatch {
		writeRPCJSON(w, http.StatusOK, responses)
		return
	}
	writeRPCJSON(w, http.StatusOK, responses[0])
}

func (s *Server) handleHTTPGet(w http.ResponseWriter, r *http.Request) {
	sessionID := strings.TrimSpace(r.Header.Get(mcpSessionHeader))
	sub, ok := s.addSubscriber(sessionID)
	if !ok {
		writeRPCJSON(w, http.StatusNotFound, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32001, Message: "unknown or terminated MCP session"},
		})
		return
	}
	defer s.removeSubscriber(sessionID, sub)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	keepalive := s.sseKeepalive
	if keepalive <= 0 {
		keepalive = 25 * time.Second
	}
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-sub.done:
			return
		case payload := <-sub.ch:
			if _, err := fmt.Fprintf(w, "event: message\ndata: %s\n\n", payload); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		case <-ticker.C:
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (s *Server) handleHTTPDelete(w http.ResponseWriter, r *http.Request) {
	sessionID := strings.TrimSpace(r.Header.Get(mcpSessionHeader))
	if sessionID == "" {
		writeRPCJSON(w, http.StatusBadRequest, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32600, Message: "Mcp-Session-Id header is required"},
		})
		return
	}
	if !s.deleteSession(sessionID) {
		writeRPCJSON(w, http.StatusNotFound, rpcResponse{
			JSONRPC: "2.0",
			Error:   &rpcError{Code: -32001, Message: "unknown or terminated MCP session"},
		})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeRPCJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

// prefersSSE returns true when the Accept header requests text/event-stream and
// does not prefer application/json (equal or higher quality weight).
func prefersSSE(accept string) bool {
	if accept == "" {
		return false
	}
	hasSSE := false
	hasJSON := false
	qSSE := 0.0
	qJSON := 0.0

	for _, part := range strings.Split(accept, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segs := strings.Split(part, ";")
		mediaType := strings.ToLower(strings.TrimSpace(segs[0]))
		q := 1.0
		for _, param := range segs[1:] {
			param = strings.TrimSpace(param)
			if strings.HasPrefix(strings.ToLower(param), "q=") {
				if parsed, err := strconv.ParseFloat(strings.TrimSpace(param[2:]), 64); err == nil {
					q = parsed
				}
			}
		}
		switch mediaType {
		case "text/event-stream":
			if !hasSSE || q > qSSE {
				hasSSE = true
				qSSE = q
			}
		case "application/json":
			if !hasJSON || q > qJSON {
				hasJSON = true
				qJSON = q
			}
		}
	}

	if !hasSSE || qSSE <= 0 {
		return false
	}
	if hasJSON && qJSON >= qSSE {
		return false
	}
	return true
}
