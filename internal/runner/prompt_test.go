package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

// stubArtifactAPI implements API with only GetArtifact backed by an in-memory map.
type stubArtifactAPI struct {
	blobs   map[string][]byte
	fetched []string
}

func (s *stubArtifactAPI) ApplyPlan(context.Context, string, string, string, model.PlanSpec) (*model.MutateResult, error) {
	return nil, nil
}
func (s *stubArtifactAPI) GetGraph(context.Context, string) (*model.GraphSnapshot, error) {
	return nil, nil
}
func (s *stubArtifactAPI) Claim(context.Context, router.ClaimRequest, time.Duration) (*router.ClaimResponse, error) {
	return nil, nil
}
func (s *stubArtifactAPI) Heartbeat(context.Context, string, int64, int) (*model.Lease, error) {
	return nil, nil
}
func (s *stubArtifactAPI) Submit(context.Context, router.SubmitRequest) (*router.SubmitResponse, error) {
	return nil, nil
}
func (s *stubArtifactAPI) VerifyReport(context.Context, string, router.VerifyReportRequest) (*router.SubmitResponse, error) {
	return nil, nil
}
func (s *stubArtifactAPI) FailLease(context.Context, router.FailRequest) (*model.Node, error) {
	return nil, nil
}
func (s *stubArtifactAPI) GetArtifact(_ context.Context, hash string) ([]byte, error) {
	s.fetched = append(s.fetched, hash)
	data, ok := s.blobs[hash]
	if !ok {
		return nil, fmt.Errorf("artifact %q not found", hash)
	}
	return data, nil
}
func (s *stubArtifactAPI) PostLog(context.Context, string, string, string, string, string) error {
	return nil
}
func (s *stubArtifactAPI) GitApply(context.Context, string, string) (map[string]any, error) {
	return nil, nil
}

func boolPtr(b bool) *bool { return &b }

func TestDefaultPrompter_ExecutorPrepareAndHydration(t *testing.T) {
	t.Parallel()

	stagingRoot := t.TempDir()
	workDir := t.TempDir()

	api := &stubArtifactAPI{
		blobs: map[string][]byte{
			"sha-spec": []byte(`{"version":1}`),
			"sha-hint": []byte("partial draft notes"),
		},
	}

	claim := &router.ClaimResponse{
		Lease: model.Lease{
			LeaseID:      "lease-exec-01",
			GraphID:      "g1",
			NodeID:       "n-impl",
			Role:         model.LeaseRoleExecutor,
			FencingToken: 2,
		},
		GraphID:      "g1",
		NodeID:       "n-impl",
		Attempt:      1,
		WorkspaceDir: workDir,
		Contract: model.Contract{
			ID:    "n-impl",
			Title: "Implement widget",
			Kind:  model.NodeKindCode,
			Goal:  "Build the widget package and emit summary.json.",
			CodeWorkspace: &model.CodeWorkspace{
				Mode:       "worktree",
				WriteScope: []string{"pkg/widget/*.go", "pkg/widget/*_test.go"},
			},
			Outputs: []model.OutputSpec{
				{Name: "code", Type: model.ArtifactTypeGitTree, Required: boolPtr(true)},
				{
					Name:     "summary.json",
					Type:     model.ArtifactTypeJSON,
					Required: boolPtr(true),
					JSONSchema: map[string]any{
						"type": "object",
					},
				},
			},
			Verification: model.VerificationSpec{
				Deterministic: []model.DeterministicGate{
					{ID: "scope", Type: "diff_scope"},
					{ID: "tests", Type: "cmd", Cmd: "go test -race ./pkg/widget/..."},
				},
			},
		},
		InputArtifacts: map[string]model.Artifact{
			"base": {
				Name:         "code",
				ArtifactID:   "git-tree-sha-ignored",
				ArtifactType: model.ArtifactTypeGitTree,
			},
			"spec.json": {
				Name:         "spec.json",
				ArtifactID:   "sha-spec",
				ArtifactType: model.ArtifactTypeJSON,
			},
		},
		HintArtifacts: []model.HintArtifact{
			{
				Name:       "draft.txt",
				ArtifactID: "sha-hint",
				Type:       model.ArtifactTypeText,
				Note:       "Captured before split",
			},
		},
	}

	prompter := NewDefaultPrompter()
	prep, err := prompter.Prepare(context.Background(), api, claim, stagingRoot)
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}

	if prep.ReadOnly {
		t.Fatalf("expected ReadOnly=false for executor worktree node")
	}
	if prep.JSONSchema != "" {
		t.Fatalf("expected empty JSONSchema for executor, got %q", prep.JSONSchema)
	}
	if prep.WorkDir != workDir {
		t.Fatalf("expected WorkDir=%q, got %q", workDir, prep.WorkDir)
	}

	expectedInDir := filepath.Join(stagingRoot, "lease-exec-01", "in")
	expectedOutDir := filepath.Join(stagingRoot, "lease-exec-01", "out")
	if prep.InputDir != expectedInDir {
		t.Fatalf("expected InputDir=%q, got %q", expectedInDir, prep.InputDir)
	}
	if prep.OutputDir != expectedOutDir {
		t.Fatalf("expected OutputDir=%q, got %q", expectedOutDir, prep.OutputDir)
	}

	// Verify staging dirs are outside workDir and hydrated files exist with expected content.
	specBytes, err := os.ReadFile(filepath.Join(expectedInDir, "spec.json"))
	if err != nil {
		t.Fatalf("expected hydrated spec.json: %v", err)
	}
	if string(specBytes) != `{"version":1}` {
		t.Fatalf("unexpected spec.json content: %q", string(specBytes))
	}

	hintBytes, err := os.ReadFile(filepath.Join(expectedInDir, "hint-draft.txt"))
	if err != nil {
		t.Fatalf("expected hydrated hint-draft.txt: %v", err)
	}
	if string(hintBytes) != "partial draft notes" {
		t.Fatalf("unexpected hint content: %q", string(hintBytes))
	}

	// Ensure git_tree input was NOT fetched via api.GetArtifact.
	for _, h := range api.fetched {
		if h == "git-tree-sha-ignored" {
			t.Fatalf("git_tree artifact should not be fetched via GetArtifact")
		}
	}

	// Verify prompt content includes all contract-scoped sections.
	mustContain := []string{
		"n-impl",
		"Implement widget",
		"Build the widget package and emit summary.json.",
		workDir,
		"pkg/widget/*.go",
		"pkg/widget/*_test.go",
		filepath.Join(expectedInDir, "spec.json"),
		filepath.Join(expectedInDir, "hint-draft.txt"),
		"Captured before split",
		filepath.Join(expectedOutDir, "summary.json"),
		"go test -race ./pkg/widget/...",
		filepath.Join(expectedOutDir, BlockedBySpecFilename),
	}
	for _, sub := range mustContain {
		if !strings.Contains(prep.Prompt, sub) {
			t.Errorf("executor prompt missing expected substring %q\nPrompt:\n%s", sub, prep.Prompt)
		}
	}
	if strings.Contains(prep.Prompt, "node_outputs") {
		t.Errorf("executor prompt must never reference node_outputs")
	}
}

func TestDefaultPrompter_ExecutorRetryLastError(t *testing.T) {
	t.Parallel()

	claim := &router.ClaimResponse{
		Lease: model.Lease{
			LeaseID: "lease-retry-02",
			Role:    model.LeaseRoleExecutor,
		},
		Attempt: 2,
		Contract: model.Contract{
			ID:   "n-retry",
			Kind: model.NodeKindCode,
			Goal: "Fix failing test.",
		},
		LastError: &model.FailureReport{
			Class:  model.FailureGateFailed,
			Reason: "deterministic_gate_failed",
			Detail: "unit test failure on attempt 1",
			GateResults: []model.GateResult{
				{
					GateID:     "tests",
					Type:       "cmd",
					Passed:     false,
					ExitCode:   1,
					StderrTail: "FAIL: TestWidget (expected 42, got 0)",
				},
			},
			VerifyReport: &model.VerifyReport{
				Passed:  false,
				Summary: "Missing edge-case check",
				Findings: []model.RubricFinding{
					{
						Criterion: "error-handling",
						Severity:  "error",
						File:      "pkg/widget/widget.go",
						Line:      27,
						Message:   "nil input panics",
					},
				},
			},
		},
	}

	prep, err := NewDefaultPrompter().Prepare(context.Background(), &stubArtifactAPI{}, claim, t.TempDir())
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}

	mustContain := []string{
		"Previous Attempt Failure",
		"GATE_FAILED",
		"deterministic_gate_failed",
		"FAIL: TestWidget (expected 42, got 0)",
		"Missing edge-case check",
		"pkg/widget/widget.go:27",
		"nil input panics",
	}
	for _, sub := range mustContain {
		if !strings.Contains(prep.Prompt, sub) {
			t.Errorf("retry prompt missing %q\nPrompt:\n%s", sub, prep.Prompt)
		}
	}
}

func TestDefaultPrompter_VerifierPrepareSmallAndLargeDiff(t *testing.T) {
	t.Parallel()

	api := &stubArtifactAPI{
		blobs: map[string][]byte{
			"sha-cand": []byte(`{"status":"ok"}`),
		},
	}

	makeClaim := func(leaseID, diff string) *router.ClaimResponse {
		return &router.ClaimResponse{
			Lease: model.Lease{
				LeaseID: leaseID,
				Role:    model.LeaseRoleVerifier,
			},
			WorkspaceDir: t.TempDir(),
			Contract: model.Contract{
				ID:    "n-verify",
				Title: "Verify widget",
				Kind:  model.NodeKindCode,
				Goal:  "Implement widget cleanly.",
				Verification: model.VerificationSpec{
					Semantic: &model.SemanticGate{
						Required: true,
						Rubric:   "Check thread safety and error propagation.",
					},
				},
			},
			CandidateArtifacts: []model.Artifact{
				{Name: "code", ArtifactID: "git-tree-cand", ArtifactType: model.ArtifactTypeGitTree},
				{Name: "report.json", ArtifactID: "sha-cand", ArtifactType: model.ArtifactTypeJSON},
			},
			DiffPatch: diff,
		}
	}

	// Small diff: inlined in prompt AND written to diff.patch.
	smallDiff := "diff --git a/a.go b/a.go\n+func Foo() {}\n"
	prompter := &DefaultPrompter{MaxInlineDiffBytes: 64}
	prepSmall, err := prompter.Prepare(context.Background(), api, makeClaim("lease-ver-small", smallDiff), t.TempDir())
	if err != nil {
		t.Fatalf("Prepare (small diff) failed: %v", err)
	}
	if !prepSmall.ReadOnly {
		t.Fatalf("expected ReadOnly=true for verifier")
	}
	if prepSmall.JSONSchema != VerifyReportJSONSchema {
		t.Fatalf("expected VerifyReportJSONSchema to be set on PreparedRun")
	}
	candPath := filepath.Join(prepSmall.InputDir, "candidate-report.json")
	if got, err := os.ReadFile(candPath); err != nil || string(got) != `{"status":"ok"}` {
		t.Fatalf("expected hydrated candidate artifact at %s, err=%v got=%q", candPath, err, string(got))
	}
	if !strings.Contains(prepSmall.Prompt, "Check thread safety and error propagation.") {
		t.Errorf("verifier prompt missing rubric")
	}
	if !strings.Contains(prepSmall.Prompt, "+func Foo() {}") {
		t.Errorf("expected small diff to be inlined in verifier prompt")
	}

	// Large diff: written to diff.patch and referenced by path instead of inlined.
	largeDiff := strings.Repeat("+line of diff content\n", 10) // > 64 bytes
	prepLarge, err := prompter.Prepare(context.Background(), api, makeClaim("lease-ver-large", largeDiff), t.TempDir())
	if err != nil {
		t.Fatalf("Prepare (large diff) failed: %v", err)
	}
	diffPath := filepath.Join(prepLarge.InputDir, "diff.patch")
	if got, err := os.ReadFile(diffPath); err != nil || string(got) != largeDiff {
		t.Fatalf("expected diff.patch at %s with full content, err=%v", diffPath, err)
	}
	if strings.Contains(prepLarge.Prompt, "+line of diff content") {
		t.Errorf("expected large diff NOT to be inlined in verifier prompt")
	}
	if !strings.Contains(prepLarge.Prompt, diffPath) {
		t.Errorf("expected verifier prompt to reference %s", diffPath)
	}
}

func TestDefaultPrompter_CollectExecutorOutputs(t *testing.T) {
	t.Parallel()

	prompter := NewDefaultPrompter()

	claim := &router.ClaimResponse{
		Contract: model.Contract{
			ID:   "n-out",
			Kind: model.NodeKindCode,
			Outputs: []model.OutputSpec{
				{Name: "code", Type: model.ArtifactTypeGitTree, Required: boolPtr(true)},
				{Name: "summary.json", Type: model.ArtifactTypeJSON, Required: boolPtr(true)},
				{Name: "notes.txt", Type: model.ArtifactTypeText, Required: boolPtr(false)},
			},
		},
	}

	t.Run("collects non-git_tree outputs and skips optional missing", func(t *testing.T) {
		outDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(outDir, "summary.json"), []byte(`{"ok":true}`), 0o644); err != nil {
			t.Fatal(err)
		}
		specs, blocked, err := prompter.CollectExecutorOutputs(&PreparedRun{OutputDir: outDir}, claim)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if blocked != nil {
			t.Fatalf("expected nil blocked signal, got %+v", blocked)
		}
		if len(specs) != 1 {
			t.Fatalf("expected 1 collected artifact, got %d: %+v", len(specs), specs)
		}
		if specs[0].Name != "summary.json" || specs[0].Type != model.ArtifactTypeJSON || string(specs[0].Content) != `{"ok":true}` {
			t.Fatalf("unexpected collected spec: %+v", specs[0])
		}
	})

	t.Run("returns error when required non-git_tree output is missing", func(t *testing.T) {
		outDir := t.TempDir()
		_, _, err := prompter.CollectExecutorOutputs(&PreparedRun{OutputDir: outDir}, claim)
		if err == nil {
			t.Fatalf("expected error for missing required output summary.json")
		}
	})

	t.Run("detects BLOCKED_BY_SPEC sentinel first", func(t *testing.T) {
		outDir := t.TempDir()
		sentinel := map[string]string{
			"reason": "missing_interface",
			"detail": "types.go does not define Widget",
		}
		raw, _ := json.Marshal(sentinel)
		if err := os.WriteFile(filepath.Join(outDir, BlockedBySpecFilename), raw, 0o644); err != nil {
			t.Fatal(err)
		}

		specs, blocked, err := prompter.CollectExecutorOutputs(&PreparedRun{OutputDir: outDir}, claim)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(specs) != 0 {
			t.Fatalf("expected no artifacts when blocked, got %+v", specs)
		}
		if blocked == nil {
			t.Fatalf("expected non-nil BlockedSignal")
		}
		if blocked.Reason != "missing_interface" || blocked.Detail != "types.go does not define Widget" {
			t.Fatalf("unexpected BlockedSignal: %+v", blocked)
		}
	})

	t.Run("returns error on malformed BLOCKED_BY_SPEC sentinel", func(t *testing.T) {
		outDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(outDir, BlockedBySpecFilename), []byte("{bad json"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, _, err := prompter.CollectExecutorOutputs(&PreparedRun{OutputDir: outDir}, claim)
		if err == nil {
			t.Fatalf("expected error for malformed blocked sentinel")
		}
	})
}

func TestDefaultPrompter_ParseVerifyReport(t *testing.T) {
	t.Parallel()

	prompter := NewDefaultPrompter()

	t.Run("raw JSON passing report", func(t *testing.T) {
		input := `{"passed": true, "summary": "All rubric checks satisfied.", "findings": []}`
		rep, err := prompter.ParseVerifyReport(input)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !rep.Passed || rep.Summary != "All rubric checks satisfied." || len(rep.Findings) != 0 {
			t.Fatalf("unexpected report: %+v", rep)
		}
	})

	t.Run("fenced markdown json block with findings", func(t *testing.T) {
		input := "I reviewed the diff and found one issue.\n\n```json\n" +
			`{"passed": false, "summary": "Race condition detected", "findings": [{"criterion": "concurrency", "severity": "error", "file": "runner.go", "line": 42, "message": "unprotected map write"}]}` +
			"\n```\n"
		rep, err := prompter.ParseVerifyReport(input)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rep.Passed {
			t.Fatalf("expected Passed=false")
		}
		if rep.Summary != "Race condition detected" {
			t.Fatalf("unexpected summary: %q", rep.Summary)
		}
		if len(rep.Findings) != 1 || rep.Findings[0].File != "runner.go" || rep.Findings[0].Line != 42 {
			t.Fatalf("unexpected findings: %+v", rep.Findings)
		}
	})

	t.Run("trailing JSON object after prose with braces in string", func(t *testing.T) {
		input := "Audit complete. Everything looks solid.\n" +
			`{"passed": true, "summary": "Verified handling of \"{}\" literals", "findings": []}`
		rep, err := prompter.ParseVerifyReport(input)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !rep.Passed || !strings.Contains(rep.Summary, `"{}"`) {
			t.Fatalf("unexpected report: %+v", rep)
		}
	})

	t.Run("invalid JSON returns error", func(t *testing.T) {
		cases := []string{
			"",
			"   ",
			"No JSON here at all.",
			"```json\n{invalid json}\n```",
			`{"summary": "missing passed boolean"}`,
		}
		for _, tc := range cases {
			if rep, err := prompter.ParseVerifyReport(tc); err == nil {
				t.Errorf("expected error for input %q, got report %+v", tc, rep)
			}
		}
	})
}
