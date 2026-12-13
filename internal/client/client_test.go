package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newTestClient(token string, handler http.Handler) *Client {
	c := New("http://dag.local", token)
	c.HTTP = &http.Client{
		Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			return rec.Result(), nil
		}),
	}
	return c
}

func TestGetConfig(t *testing.T) {
	want := &config.Config{
		TierAgents: map[string]config.TierAgent{
			"fast": {
				Runtime:         "agy",
				Model:           "gemini-4-hydrogen",
				ShadowUSDPerRun: 0.05,
			},
			"frontier": {
				Runtime:         "agy",
				Model:           "gemini-4-neon-high",
				ShadowUSDPerRun: 1.25,
			},
		},
	}

	c := newTestClient("secret-token", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/v1/config" {
			t.Fatalf("path = %s, want /v1/config", r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-token" {
			t.Fatalf("Authorization = %q, want %q", got, "Bearer secret-token")
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(want); err != nil {
			t.Fatalf("encode response: %v", err)
		}
	}))

	got, err := c.GetConfig(context.Background())
	if err != nil {
		t.Fatalf("GetConfig error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GetConfig = %+v, want %+v", got, want)
	}
}

func TestPutConfig(t *testing.T) {
	in := &config.Config{
		TierAgents: map[string]config.TierAgent{
			"standard": {
				Runtime:         "agy",
				Model:           "gemini-4-neon",
				ShadowUSDPerRun: 0.30,
			},
		},
	}
	want := config.DefaultConfig()
	want.TierAgents["standard"] = in.TierAgents["standard"]

	c := newTestClient("put-token", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			t.Fatalf("method = %s, want PUT", r.Method)
		}
		if r.URL.Path != "/v1/config" {
			t.Fatalf("path = %s, want /v1/config", r.URL.Path)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Fatalf("Content-Type = %q, want application/json", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer put-token" {
			t.Fatalf("Authorization = %q, want %q", got, "Bearer put-token")
		}
		var reqCfg config.Config
		if err := json.NewDecoder(r.Body).Decode(&reqCfg); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		if !reflect.DeepEqual(&reqCfg, in) {
			t.Fatalf("request config = %+v, want %+v", reqCfg, *in)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(want); err != nil {
			t.Fatalf("encode response: %v", err)
		}
	}))

	got, err := c.PutConfig(context.Background(), in)
	if err != nil {
		t.Fatalf("PutConfig error = %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("PutConfig = %+v, want %+v", got, want)
	}
}

func TestGetNodeDiff(t *testing.T) {
	c := newTestClient("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("method = %s, want GET", r.Method)
		}
		wantEscapedPath := "/v1/graphs/graph%2F1/nodes/node%202/diff"
		if got := r.URL.EscapedPath(); got != wantEscapedPath {
			t.Fatalf("EscapedPath = %q, want %q", got, wantEscapedPath)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"graph_id":   "graph/1",
			"node_id":    "node 2",
			"base_sha":   "abc123",
			"commit_sha": "def456",
			"diff":       "diff --git a/foo.go b/foo.go\n",
		})
	}))

	got, err := c.GetNodeDiff(context.Background(), "graph/1", "node 2")
	if err != nil {
		t.Fatalf("GetNodeDiff error = %v", err)
	}
	if got["graph_id"] != "graph/1" || got["node_id"] != "node 2" {
		t.Fatalf("unexpected IDs in response: %+v", got)
	}
	if got["base_sha"] != "abc123" || got["commit_sha"] != "def456" {
		t.Fatalf("unexpected SHAs in response: %+v", got)
	}
	if got["diff"] != "diff --git a/foo.go b/foo.go\n" {
		t.Fatalf("unexpected diff in response: %+v", got)
	}
}

func TestErrorDecoding(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   map[string]any
		call   func(*Client) error
		verify func(*testing.T, error)
	}{
		{
			name:   "400 validation error",
			status: http.StatusBadRequest,
			body: map[string]any{
				"code":  "VALIDATION_ERROR",
				"error": "invalid config json",
			},
			call: func(c *Client) error {
				_, err := c.PutConfig(context.Background(), &config.Config{})
				return err
			},
			verify: func(t *testing.T, err error) {
				var ve *model.ValidationError
				if !errors.As(err, &ve) {
					t.Fatalf("expected *model.ValidationError, got %T (%v)", err, err)
				}
				if ve.Message != "invalid config json" {
					t.Fatalf("ValidationError.Message = %q, want %q", ve.Message, "invalid config json")
				}
			},
		},
		{
			name:   "404 not found error",
			status: http.StatusNotFound,
			body: map[string]any{
				"code":    "NOT_FOUND",
				"message": "graph not found",
			},
			call: func(c *Client) error {
				_, err := c.GetNodeDiff(context.Background(), "missing", "n1")
				return err
			},
			verify: func(t *testing.T, err error) {
				var nfe *model.NotFoundError
				if !errors.As(err, &nfe) {
					t.Fatalf("expected *model.NotFoundError, got %T (%v)", err, err)
				}
				if nfe.Message != "graph not found" {
					t.Fatalf("NotFoundError.Message = %q, want %q", nfe.Message, "graph not found")
				}
			},
		},
		{
			name:   "409 OCC_CONFLICT",
			status: http.StatusConflict,
			body: map[string]any{
				"code":            "OCC_CONFLICT",
				"error":           "version mismatch",
				"current_version": 7,
				"missing_events": []map[string]any{
					{"seq": 6, "type": "NODE_UPDATED"},
				},
			},
			call: func(c *Client) error {
				_, err := c.Mutate(context.Background(), "g1", "actor1", model.MutateRequest{})
				return err
			},
			verify: func(t *testing.T, err error) {
				var ce *model.ConflictError
				if !errors.As(err, &ce) {
					t.Fatalf("expected *model.ConflictError, got %T (%v)", err, err)
				}
				if ce.Code != "OCC_CONFLICT" || ce.CurrentVersion != 7 || len(ce.MissingEvents) != 1 {
					t.Fatalf("unexpected ConflictError: %+v", ce)
				}
				if ce.Message != "version mismatch" {
					t.Fatalf("ConflictError.Message = %q, want %q", ce.Message, "version mismatch")
				}
			},
		},
		{
			name:   "409 LEASE_REVOKED",
			status: http.StatusConflict,
			body: map[string]any{
				"code":     "LEASE_REVOKED",
				"error":    "lease preempted",
				"lease_id": "lease-123",
			},
			call: func(c *Client) error {
				_, err := c.Heartbeat(context.Background(), "lease-123", 2, 60)
				return err
			},
			verify: func(t *testing.T, err error) {
				var lre *model.LeaseRevokedError
				if !errors.As(err, &lre) {
					t.Fatalf("expected *model.LeaseRevokedError, got %T (%v)", err, err)
				}
				if lre.LeaseID != "lease-123" || lre.Message != "lease preempted" {
					t.Fatalf("unexpected LeaseRevokedError: %+v", lre)
				}
			},
		},
		{
			name:   "500 internal error",
			status: http.StatusInternalServerError,
			body: map[string]any{
				"error": "disk full",
			},
			call: func(c *Client) error {
				_, err := c.GetConfig(context.Background())
				return err
			},
			verify: func(t *testing.T, err error) {
				if err == nil || !strings.Contains(err.Error(), "http 500: disk full") {
					t.Fatalf("unexpected error: %v", err)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestClient("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(tc.body)
			}))
			err := tc.call(c)
			if err == nil {
				t.Fatal("expected non-nil error")
			}
			tc.verify(t, err)
		})
	}
}
