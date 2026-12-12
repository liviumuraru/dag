package server

import (
	"encoding/json"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/liviumuraru/dag/internal/model"
)

// WSFrame is the envelope pushed over WS /v1/graphs/{id}/stream.
type WSFrame struct {
	Type     string               `json:"type"` // snapshot | event | log
	Snapshot *model.GraphSnapshot `json:"snapshot,omitempty"`
	Event    *model.Event         `json:"event,omitempty"`
	Log      *LogChunk            `json:"log,omitempty"`
}

// LogChunk carries live streaming log output for a node attempt.
type LogChunk struct {
	GraphID   string `json:"graph_id"`
	NodeID    string `json:"node_id"`
	LeaseID   string `json:"lease_id,omitempty"`
	Stream    string `json:"stream,omitempty"` // stdout | stderr | info
	Text      string `json:"text"`
	Timestamp int64  `json:"timestamp"`
}

type wsClient struct {
	graphID string
	conn    *websocket.Conn
	send    chan []byte
}

// Hub manages WebSocket subscribers per graph and claim wakeup signals.
type Hub struct {
	mu      sync.RWMutex
	clients map[string]map[*wsClient]struct{}

	wakeMu   sync.Mutex
	wakeCh   chan struct{}
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[string]map[*wsClient]struct{}),
		wakeCh:  make(chan struct{}),
	}
}

// WakeSignal returns a channel closed whenever new work or state changes arrive.
func (h *Hub) WakeSignal() <-chan struct{} {
	h.wakeMu.Lock()
	defer h.wakeMu.Unlock()
	return h.wakeCh
}

func (h *Hub) notifyWake() {
	h.wakeMu.Lock()
	close(h.wakeCh)
	h.wakeCh = make(chan struct{})
	h.wakeMu.Unlock()
}

func (h *Hub) Register(graphID string, conn *websocket.Conn) *wsClient {
	c := &wsClient{
		graphID: graphID,
		conn:    conn,
		send:    make(chan []byte, 256),
	}
	h.mu.Lock()
	if h.clients[graphID] == nil {
		h.clients[graphID] = make(map[*wsClient]struct{})
	}
	h.clients[graphID][c] = struct{}{}
	h.mu.Unlock()
	return c
}

func (h *Hub) Unregister(c *wsClient) {
	h.mu.Lock()
	if set, ok := h.clients[c.graphID]; ok {
		if _, exists := set[c]; exists {
			delete(set, c)
			close(c.send)
		}
		if len(set) == 0 {
			delete(h.clients, c.graphID)
		}
	}
	h.mu.Unlock()
}

// BroadcastEvent publishes a committed event to all WS subscribers of that graph and wakes claim waiters.
func (h *Hub) BroadcastEvent(ev model.Event) {
	h.notifyWake()

	frame, err := json.Marshal(WSFrame{Type: "event", Event: &ev})
	if err != nil {
		return
	}
	h.broadcastRaw(ev.GraphID, frame)
}

// BroadcastLog publishes a live log chunk to all WS subscribers of that graph.
func (h *Hub) BroadcastLog(chunk LogChunk) {
	frame, err := json.Marshal(WSFrame{Type: "log", Log: &chunk})
	if err != nil {
		return
	}
	h.broadcastRaw(chunk.GraphID, frame)
}

func (h *Hub) broadcastRaw(graphID string, msg []byte) {
	h.mu.RLock()
	set := h.clients[graphID]
	clients := make([]*wsClient, 0, len(set))
	for c := range set {
		clients = append(clients, c)
	}
	h.mu.RUnlock()

	for _, c := range clients {
		select {
		case c.send <- msg:
		default:
			// Slow consumer dropped; client reconnects with after_seq
		}
	}
}
