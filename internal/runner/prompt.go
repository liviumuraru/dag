package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
)

// BlockedBySpecFilename is the sentinel file an executor writes inside its out-of-tree
// OutputDir to signal that the node contract is contradictory, underspecified, or
// impossible within the declared write_scope.
const BlockedBySpecFilename = ".blocked_by_spec.json"

// DefaultMaxInlineDiffBytes is the maximum size of a verifier DiffPatch that will be
// inlined directly in the prompt before falling back to a file reference (<inDir>/diff.patch).
const DefaultMaxInlineDiffBytes = 16 * 1024

// VerifyReportJSONSchema is the JSON Schema passed to semantic verifier backends so they
// emit a structured model.VerifyReport payload.
const VerifyReportJSONSchema = `{
  "type": "object",
  "required": ["passed", "summary", "findings"],
  "properties": {
    "passed": {
      "type": "boolean"
    },
    "summary": {
      "type": "string"
    },
    "findings": {
      "type": "array",
      "items": {
        "type": "object",
        "required": ["criterion", "severity", "message"],
        "properties": {
          "criterion": { "type": "string" },
          "severity": { "type": "string", "enum": ["error", "warning", "info"] },
          "file": { "type": "string" },
          "line": { "type": "integer" },
          "message": { "type": "string" }
        }
      }
    }
  }
}`

// DefaultPrompter implements Prompter with strict Agent Output Isolation and
// out-of-tree artifact staging.
type DefaultPrompter struct {
	// MaxInlineDiffBytes controls when DiffPatch is referenced via <inDir>/diff.patch
	// instead of inlined in the verifier prompt. If <= 0, DefaultMaxInlineDiffBytes is used.
	MaxInlineDiffBytes int
}

var _ Prompter = (*DefaultPrompter)(nil)

// NewDefaultPrompter returns a new DefaultPrompter implementing Prompter.
func NewDefaultPrompter() Prompter {
	return &DefaultPrompter{}
}

type stagedArtifact struct {
	Name string
	Type model.ArtifactType
	Path string
	Note string
}

// Prepare creates out-of-tree staging directories (<stagingRoot>/<lease_id>/in and out),
// hydrates declared non-git_tree input/hint/candidate artifacts via api.GetArtifact, and
// builds a contract-scoped executor or verifier prompt without ever referencing node_outputs.
func (p *DefaultPrompter) Prepare(ctx context.Context, api API, claim *router.ClaimResponse, stagingRoot string) (*PreparedRun, error) {
	if claim == nil {
		return nil, errors.New("prepare: claim response is nil")
	}

	root := strings.TrimSpace(stagingRoot)
	if root == "" {
		root = filepath.Join(os.TempDir(), "dag-runner-staging")
	}

	leaseSeg := sanitizePathSegment(claim.Lease.LeaseID)
	if leaseSeg == "" {
		leaseSeg = sanitizePathSegment(fmt.Sprintf("%s-%s-a%d", claim.GraphID, claim.NodeID, claim.Attempt))
	}
	if leaseSeg == "" {
		leaseSeg = "lease"
	}

	stagingDir := filepath.Join(root, leaseSeg)
	inDir := filepath.Join(stagingDir, "in")
	outDir := filepath.Join(stagingDir, "out")

	if err := os.MkdirAll(inDir, 0o755); err != nil {
		return nil, fmt.Errorf("prepare: create input staging dir: %w", err)
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, fmt.Errorf("prepare: create output staging dir: %w", err)
	}

	// Hydrate declared non-git_tree input artifacts in deterministic key order.
	var stagedInputs []stagedArtifact
	var gitTreeInputs []string
	if len(claim.InputArtifacts) > 0 {
		keys := make([]string, 0, len(claim.InputArtifacts))
		for k := range claim.InputArtifacts {
			keys = append(keys, k)
		}
		sort.Strings(keys)

		for _, name := range keys {
			art := claim.InputArtifacts[name]
			if art.ArtifactType == model.ArtifactTypeGitTree {
				gitTreeInputs = append(gitTreeInputs, name)
				continue
			}
			if art.ArtifactID == "" {
				continue
			}
			if api == nil {
				return nil, fmt.Errorf("prepare: api is nil while hydrating input artifact %q", name)
			}
			data, err := api.GetArtifact(ctx, art.ArtifactID)
			if err != nil {
				return nil, fmt.Errorf("prepare: fetch input artifact %q (%s): %w", name, art.ArtifactID, err)
			}
			dest := filepath.Join(inDir, sanitizePathSegment(name))
			if err := os.WriteFile(dest, data, 0o644); err != nil {
				return nil, fmt.Errorf("prepare: write input artifact %q: %w", name, err)
			}
			stagedInputs = append(stagedInputs, stagedArtifact{
				Name: name,
				Type: art.ArtifactType,
				Path: dest,
			})
		}
	}

	// Hydrate hint artifacts (e.g. partial drafts from SPLIT_NODE).
	var stagedHints []stagedArtifact
	for _, hint := range claim.HintArtifacts {
		if hint.Type == model.ArtifactTypeGitTree || hint.ArtifactID == "" {
			if strings.TrimSpace(hint.Note) != "" {
				stagedHints = append(stagedHints, stagedArtifact{
					Name: hint.Name,
					Type: hint.Type,
					Note: hint.Note,
				})
			}
			continue
		}
		if api == nil {
			return nil, fmt.Errorf("prepare: api is nil while hydrating hint artifact %q", hint.Name)
		}
		data, err := api.GetArtifact(ctx, hint.ArtifactID)
		if err != nil {
			return nil, fmt.Errorf("prepare: fetch hint artifact %q (%s): %w", hint.Name, hint.ArtifactID, err)
		}
		dest := filepath.Join(inDir, "hint-"+sanitizePathSegment(hint.Name))
		if err := os.WriteFile(dest, data, 0o644); err != nil {
			return nil, fmt.Errorf("prepare: write hint artifact %q: %w", hint.Name, err)
		}
		stagedHints = append(stagedHints, stagedArtifact{
			Name: hint.Name,
			Type: hint.Type,
			Path: dest,
			Note: hint.Note,
		})
	}

	workDir := strings.TrimSpace(claim.WorkspaceDir)
	if workDir == "" {
		workDir = stagingDir
	}

	isVerifier := claim.Lease.Role == model.LeaseRoleVerifier
	readOnly := isVerifier || (claim.Contract.CodeWorkspace != nil && claim.Contract.CodeWorkspace.Mode == "read_only")

	prep := &PreparedRun{
		WorkDir:    workDir,
		StagingDir: stagingDir,
		InputDir:   inDir,
		OutputDir:  outDir,
		ReadOnly:   readOnly,
	}

	if isVerifier {
		var stagedCandidates []stagedArtifact
		var gitTreeCandidates []string
		for _, cand := range claim.CandidateArtifacts {
			if cand.ArtifactType == model.ArtifactTypeGitTree {
				gitTreeCandidates = append(gitTreeCandidates, cand.Name)
				continue
			}
			if cand.ArtifactID == "" {
				continue
			}
			if api == nil {
				return nil, fmt.Errorf("prepare: api is nil while hydrating candidate artifact %q", cand.Name)
			}
			data, err := api.GetArtifact(ctx, cand.ArtifactID)
			if err != nil {
				return nil, fmt.Errorf("prepare: fetch candidate artifact %q (%s): %w", cand.Name, cand.ArtifactID, err)
			}
			dest := filepath.Join(inDir, "candidate-"+sanitizePathSegment(cand.Name))
			if err := os.WriteFile(dest, data, 0o644); err != nil {
				return nil, fmt.Errorf("prepare: write candidate artifact %q: %w", cand.Name, err)
			}
			stagedCandidates = append(stagedCandidates, stagedArtifact{
				Name: cand.Name,
				Type: cand.ArtifactType,
				Path: dest,
			})
		}

		var diffFilePath string
		if claim.DiffPatch != "" {
			diffFilePath = filepath.Join(inDir, "diff.patch")
			if err := os.WriteFile(diffFilePath, []byte(claim.DiffPatch), 0o644); err != nil {
				return nil, fmt.Errorf("prepare: write diff.patch: %w", err)
			}
		}

		prep.JSONSchema = VerifyReportJSONSchema
		prep.Prompt = p.buildVerifierPrompt(claim, stagedInputs, gitTreeInputs, stagedCandidates, gitTreeCandidates, diffFilePath)
		return prep, nil
	}

	prep.Prompt = p.buildExecutorPrompt(claim, outDir, stagedInputs, gitTreeInputs, stagedHints)
	return prep, nil
}

func (p *DefaultPrompter) maxInlineDiffBytes() int {
	if p != nil && p.MaxInlineDiffBytes > 0 {
		return p.MaxInlineDiffBytes
	}
	return DefaultMaxInlineDiffBytes
}

func (p *DefaultPrompter) buildExecutorPrompt(
	claim *router.ClaimResponse,
	outDir string,
	stagedInputs []stagedArtifact,
	gitTreeInputs []string,
	stagedHints []stagedArtifact,
) string {
	var b strings.Builder
	c := claim.Contract

	b.WriteString("# DAG Executor Task\n\n")
	fmt.Fprintf(&b, "- **Node ID:** `%s`\n", c.ID)
	if c.Title != "" {
		fmt.Fprintf(&b, "- **Title:** %s\n", c.Title)
	}
	fmt.Fprintf(&b, "- **Kind:** `%s`\n", c.Kind)
	if claim.Attempt > 0 {
		fmt.Fprintf(&b, "- **Attempt:** %d\n", claim.Attempt)
	}
	if claim.WorkspaceDir != "" {
		fmt.Fprintf(&b, "- **Workspace:** `%s`\n", claim.WorkspaceDir)
	}
	b.WriteString("\n")

	b.WriteString("## Goal\n\n")
	b.WriteString(strings.TrimSpace(c.Goal))
	b.WriteString("\n\n")

	if c.CodeWorkspace != nil && len(c.CodeWorkspace.WriteScope) > 0 {
		b.WriteString("## Write Scope (Strict)\n\n")
		b.WriteString("Work strictly inside the workspace above. You may ONLY create or edit files matching these globs:\n")
		for _, glob := range c.CodeWorkspace.WriteScope {
			fmt.Fprintf(&b, "- `%s`\n", glob)
		}
		b.WriteString("\nDo NOT modify files outside `write_scope` and do NOT leave temporary files in the git worktree.\n\n")
	}

	if len(stagedInputs) > 0 || len(gitTreeInputs) > 0 {
		b.WriteString("## Declared Inputs\n\n")
		for _, name := range gitTreeInputs {
			fmt.Fprintf(&b, "- `%s` (`git_tree`): already merged and checked out in `%s`.\n", name, claim.WorkspaceDir)
		}
		for _, in := range stagedInputs {
			fmt.Fprintf(&b, "- `%s` (`%s`): `%s`\n", in.Name, in.Type, in.Path)
		}
		b.WriteString("\n")
	}

	if len(stagedHints) > 0 {
		b.WriteString("## Hint Artifacts\n\n")
		for _, h := range stagedHints {
			if h.Path != "" {
				fmt.Fprintf(&b, "- `%s` (`%s`): `%s`", h.Name, h.Type, h.Path)
			} else {
				fmt.Fprintf(&b, "- `%s` (`%s`)", h.Name, h.Type)
			}
			if strings.TrimSpace(h.Note) != "" {
				fmt.Fprintf(&b, " — %s", strings.TrimSpace(h.Note))
			}
			b.WriteString("\n")
		}
		b.WriteString("\n")
	}

	if len(c.Outputs) > 0 {
		b.WriteString("## Declared Outputs\n\n")
		for _, out := range c.Outputs {
			reqLabel := "required"
			if !out.IsRequired() {
				reqLabel = "optional"
			}
			if out.Type == model.ArtifactTypeGitTree {
				fmt.Fprintf(&b, "- `%s` (`git_tree`, %s): collected automatically from committed/modified files in `%s`.\n", out.Name, reqLabel, claim.WorkspaceDir)
				continue
			}
			outPath := filepath.Join(outDir, sanitizePathSegment(out.Name))
			fmt.Fprintf(&b, "- `%s` (`%s`, %s): write to `%s`\n", out.Name, out.Type, reqLabel, outPath)
			if len(out.JSONSchema) > 0 {
				if raw, err := json.MarshalIndent(out.JSONSchema, "  ", "  "); err == nil {
					fmt.Fprintf(&b, "  JSON Schema:\n  ```json\n  %s\n  ```\n", string(raw))
				}
			}
		}
		b.WriteString("\n")
	}

	if len(c.Verification.Deterministic) > 0 {
		b.WriteString("## Deterministic Verification Gates (Pre-Check Before Finishing)\n\n")
		for _, g := range c.Verification.Deterministic {
			fmt.Fprintf(&b, "- `%s` (`%s`)", g.ID, g.Type)
			switch g.Type {
			case "cmd":
				if g.Cmd != "" {
					fmt.Fprintf(&b, ": run `%s`", g.Cmd)
				}
			case "diff_scope":
				if len(g.AllowedPaths) > 0 {
					fmt.Fprintf(&b, ": allowed paths %v", g.AllowedPaths)
				} else {
					b.WriteString(": enforce contract write_scope")
				}
			case "file_exists":
				if g.Path != "" {
					fmt.Fprintf(&b, ": file `%s` must exist", g.Path)
				}
			case "json_schema":
				if g.TargetOutput != "" {
					fmt.Fprintf(&b, ": output `%s` must match JSON schema", g.TargetOutput)
				}
			}
			b.WriteString("\n")
		}
		b.WriteString("\n")
	}

	if claim.LastError != nil {
		writeLastErrorSection(&b, claim.LastError)
	}

	blockedPath := filepath.Join(outDir, BlockedBySpecFilename)
	b.WriteString("## Blocked-by-Spec Escape Hatch\n\n")
	fmt.Fprintf(&b, "If this contract is contradictory, underspecified, or impossible within `write_scope`, stop immediately and write a JSON file to `%s` with the shape:\n", blockedPath)
	b.WriteString("```json\n{\"reason\": \"short_machine_reason\", \"detail\": \"Clear explanation of the contradiction or missing interface\"}\n```\n")

	return b.String()
}

func (p *DefaultPrompter) buildVerifierPrompt(
	claim *router.ClaimResponse,
	stagedInputs []stagedArtifact,
	gitTreeInputs []string,
	stagedCandidates []stagedArtifact,
	gitTreeCandidates []string,
	diffFilePath string,
) string {
	var b strings.Builder
	c := claim.Contract

	b.WriteString("# DAG Semantic Verifier Task (Read-Only)\n\n")
	b.WriteString("You are an independent read-only verifier. **DO NOT edit, create, or delete any repository files.**\n")
	b.WriteString("Audit the candidate outputs strictly against the contract goal and semantic verification rubric below.\n\n")

	fmt.Fprintf(&b, "- **Node ID:** `%s`\n", c.ID)
	if c.Title != "" {
		fmt.Fprintf(&b, "- **Title:** %s\n", c.Title)
	}
	fmt.Fprintf(&b, "- **Kind:** `%s`\n", c.Kind)
	if claim.Attempt > 0 {
		fmt.Fprintf(&b, "- **Attempt:** %d\n", claim.Attempt)
	}
	if claim.WorkspaceDir != "" {
		fmt.Fprintf(&b, "- **Workspace (Read-Only):** `%s`\n", claim.WorkspaceDir)
	}
	b.WriteString("\n")

	b.WriteString("## Contract Goal\n\n")
	b.WriteString(strings.TrimSpace(c.Goal))
	b.WriteString("\n\n")

	b.WriteString("## Semantic Verification Rubric\n\n")
	if c.Verification.Semantic != nil && strings.TrimSpace(c.Verification.Semantic.Rubric) != "" {
		b.WriteString(strings.TrimSpace(c.Verification.Semantic.Rubric))
		b.WriteString("\n\n")
	} else {
		b.WriteString("Verify that the candidate outputs fully satisfy the contract goal without defects, scope violations, or regressions.\n\n")
	}

	if len(stagedInputs) > 0 || len(gitTreeInputs) > 0 {
		b.WriteString("## Declared Inputs\n\n")
		for _, name := range gitTreeInputs {
			fmt.Fprintf(&b, "- `%s` (`git_tree`): checked out in `%s`.\n", name, claim.WorkspaceDir)
		}
		for _, in := range stagedInputs {
			fmt.Fprintf(&b, "- `%s` (`%s`): `%s`\n", in.Name, in.Type, in.Path)
		}
		b.WriteString("\n")
	}

	if len(stagedCandidates) > 0 || len(gitTreeCandidates) > 0 {
		b.WriteString("## Candidate Artifacts\n\n")
		for _, name := range gitTreeCandidates {
			fmt.Fprintf(&b, "- `%s` (`git_tree`): see git diff and read-only workspace `%s`.\n", name, claim.WorkspaceDir)
		}
		for _, cand := range stagedCandidates {
			fmt.Fprintf(&b, "- `%s` (`%s`): `%s`\n", cand.Name, cand.Type, cand.Path)
		}
		b.WriteString("\n")
	}

	if claim.DiffPatch != "" {
		b.WriteString("## Candidate Git Diff\n\n")
		if len(claim.DiffPatch) <= p.maxInlineDiffBytes() {
			if diffFilePath != "" {
				fmt.Fprintf(&b, "Also saved at `%s`.\n\n", diffFilePath)
			}
			b.WriteString("```diff\n")
			b.WriteString(claim.DiffPatch)
			if !strings.HasSuffix(claim.DiffPatch, "\n") {
				b.WriteString("\n")
			}
			b.WriteString("```\n\n")
		} else {
			fmt.Fprintf(&b, "The unified diff is %d bytes (too large to inline). Inspect the full diff at `%s`.\n\n", len(claim.DiffPatch), diffFilePath)
		}
	}

	b.WriteString("## Required Response Format\n\n")
	b.WriteString("Respond with ONLY a valid JSON object matching this schema (no extra commentary outside JSON):\n")
	b.WriteString("```json\n")
	b.WriteString(VerifyReportJSONSchema)
	b.WriteString("\n```\n")

	return b.String()
}

func writeLastErrorSection(b *strings.Builder, lastErr *model.FailureReport) {
	b.WriteString("## Previous Attempt Failure (Retry Context)\n\n")
	b.WriteString("Fix every issue reported below from the previous attempt:\n\n")
	if lastErr.Class != "" {
		fmt.Fprintf(b, "- **Failure Class:** `%s`\n", lastErr.Class)
	}
	if lastErr.Reason != "" {
		fmt.Fprintf(b, "- **Reason:** %s\n", lastErr.Reason)
	}
	if lastErr.Detail != "" {
		fmt.Fprintf(b, "- **Detail:** %s\n", lastErr.Detail)
	}

	if len(lastErr.GateResults) > 0 {
		b.WriteString("\n### Gate Results\n")
		for _, gr := range lastErr.GateResults {
			status := "PASSED"
			if !gr.Passed {
				status = "FAILED"
			}
			fmt.Fprintf(b, "- `%s` (`%s`): **%s**", gr.GateID, gr.Type, status)
			if gr.ExitCode != 0 {
				fmt.Fprintf(b, " (exit code %d)", gr.ExitCode)
			}
			if gr.Error != "" {
				fmt.Fprintf(b, " — %s", gr.Error)
			}
			b.WriteString("\n")
			if len(gr.Violations) > 0 {
				fmt.Fprintf(b, "  Violations: %s\n", strings.Join(gr.Violations, ", "))
			}
			if strings.TrimSpace(gr.StdoutTail) != "" {
				fmt.Fprintf(b, "  Stdout:\n  ```\n  %s\n  ```\n", strings.TrimSpace(gr.StdoutTail))
			}
			if strings.TrimSpace(gr.StderrTail) != "" {
				fmt.Fprintf(b, "  Stderr:\n  ```\n  %s\n  ```\n", strings.TrimSpace(gr.StderrTail))
			}
		}
	}

	if lastErr.VerifyReport != nil {
		b.WriteString("\n### Semantic Verifier Feedback\n")
		if lastErr.VerifyReport.Summary != "" {
			fmt.Fprintf(b, "Summary: %s\n", lastErr.VerifyReport.Summary)
		}
		for _, f := range lastErr.VerifyReport.Findings {
			loc := ""
			if f.File != "" {
				loc = f.File
				if f.Line > 0 {
					loc = fmt.Sprintf("%s:%d", f.File, f.Line)
				}
				loc = " [" + loc + "]"
			}
			sev := f.Severity
			if sev == "" {
				sev = "error"
			}
			fmt.Fprintf(b, "- (%s) %s%s: %s\n", sev, f.Criterion, loc, f.Message)
		}
	}

	if len(lastErr.ConflictFiles) > 0 {
		fmt.Fprintf(b, "\n### Conflict Files\n- %s\n", strings.Join(lastErr.ConflictFiles, "\n- "))
	}

	if strings.TrimSpace(lastErr.ReverifyFailureDiff) != "" {
		b.WriteString("\n### Re-verification Failure Diff\n```diff\n")
		b.WriteString(strings.TrimSpace(lastErr.ReverifyFailureDiff))
		b.WriteString("\n```\n")
	}

	b.WriteString("\n")
}

// CollectExecutorOutputs inspects prep.OutputDir for a BLOCKED_BY_SPEC sentinel first,
// and otherwise collects all declared non-git_tree outputs into SubmitArtifactSpecs.
func (p *DefaultPrompter) CollectExecutorOutputs(prep *PreparedRun, claim *router.ClaimResponse) ([]router.SubmitArtifactSpec, *BlockedSignal, error) {
	if prep == nil {
		return nil, nil, errors.New("collect outputs: prepared run is nil")
	}
	if claim == nil {
		return nil, nil, errors.New("collect outputs: claim response is nil")
	}

	// Check BLOCKED_BY_SPEC escape hatch first.
	blockedPath := filepath.Join(prep.OutputDir, BlockedBySpecFilename)
	if data, err := os.ReadFile(blockedPath); err == nil {
		var raw struct {
			Reason string `json:"reason"`
			Detail string `json:"detail"`
		}
		if err := json.Unmarshal(data, &raw); err != nil {
			return nil, nil, fmt.Errorf("collect outputs: parse %s: %w", BlockedBySpecFilename, err)
		}
		reason := strings.TrimSpace(raw.Reason)
		if reason == "" {
			reason = "blocked_by_spec"
		}
		return nil, &BlockedSignal{
			Reason: reason,
			Detail: strings.TrimSpace(raw.Detail),
		}, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("collect outputs: read %s: %w", BlockedBySpecFilename, err)
	}

	var specs []router.SubmitArtifactSpec
	for _, out := range claim.Contract.Outputs {
		if out.Type == model.ArtifactTypeGitTree {
			continue
		}
		outPath := filepath.Join(prep.OutputDir, sanitizePathSegment(out.Name))
		data, err := os.ReadFile(outPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if out.IsRequired() {
					return nil, nil, fmt.Errorf("collect outputs: required output %q not found at %s", out.Name, outPath)
				}
				continue
			}
			return nil, nil, fmt.Errorf("collect outputs: read output %q: %w", out.Name, err)
		}
		specs = append(specs, router.SubmitArtifactSpec{
			Name:    out.Name,
			Type:    out.Type,
			Content: data,
		})
	}

	return specs, nil, nil
}

// ParseVerifyReport extracts and validates a model.VerifyReport JSON object from
// a verifier's final output text, supporting raw JSON, fenced ```json blocks, and
// trailing JSON objects embedded in prose.
func (p *DefaultPrompter) ParseVerifyReport(finalText string) (*model.VerifyReport, error) {
	trimmed := strings.TrimSpace(finalText)
	if trimmed == "" {
		return nil, errors.New("parse verify report: empty verifier output")
	}

	// 1. Direct raw JSON.
	if report, ok := decodeVerifyReport(trimmed); ok {
		return report, nil
	}

	// 2. Fenced markdown code blocks (prefer ```json blocks, searching from last to first).
	jsonBlocks, otherBlocks := extractFencedBlocks(trimmed)
	for i := len(jsonBlocks) - 1; i >= 0; i-- {
		if report, ok := decodeVerifyReport(jsonBlocks[i]); ok {
			return report, nil
		}
	}
	for i := len(otherBlocks) - 1; i >= 0; i-- {
		if report, ok := decodeVerifyReport(otherBlocks[i]); ok {
			return report, nil
		}
	}

	// 3. Balanced JSON objects embedded in prose (e.g. trailing JSON object), last to first.
	candidates := extractBalancedJSONObjects(trimmed)
	for i := len(candidates) - 1; i >= 0; i-- {
		if report, ok := decodeVerifyReport(candidates[i]); ok {
			return report, nil
		}
	}

	return nil, errors.New("parse verify report: no valid VerifyReport JSON object found in verifier output")
}

func decodeVerifyReport(raw string) (*model.VerifyReport, bool) {
	s := strings.TrimSpace(raw)
	if s == "" || s[0] != '{' {
		return nil, false
	}
	var payload struct {
		Passed   *bool                 `json:"passed"`
		Summary  string                `json:"summary"`
		Findings []model.RubricFinding `json:"findings"`
	}
	if err := json.Unmarshal([]byte(s), &payload); err != nil {
		return nil, false
	}
	if payload.Passed == nil {
		return nil, false
	}
	return &model.VerifyReport{
		Passed:   *payload.Passed,
		Summary:  strings.TrimSpace(payload.Summary),
		Findings: payload.Findings,
	}, true
}

func extractFencedBlocks(text string) (jsonBlocks []string, otherBlocks []string) {
	lines := strings.Split(text, "\n")
	inBlock := false
	isJSON := false
	var buf strings.Builder

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inBlock {
			if strings.HasPrefix(trimmed, "```") {
				lang := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(trimmed, "```")))
				inBlock = true
				isJSON = lang == "json"
				buf.Reset()
			}
			continue
		}
		if strings.HasPrefix(trimmed, "```") {
			block := strings.TrimSpace(buf.String())
			if block != "" {
				if isJSON {
					jsonBlocks = append(jsonBlocks, block)
				} else {
					otherBlocks = append(otherBlocks, block)
				}
			}
			inBlock = false
			isJSON = false
			buf.Reset()
			continue
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
	}
	return jsonBlocks, otherBlocks
}

func extractBalancedJSONObjects(text string) []string {
	var results []string
	depth := 0
	start := -1
	inString := false
	escaped := false

	for i := 0; i < len(text); i++ {
		ch := text[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inString = false
			}
			continue
		}

		switch ch {
		case '"':
			inString = true
		case '{':
			if depth == 0 {
				start = i
			}
			depth++
		case '}':
			if depth > 0 {
				depth--
				if depth == 0 && start >= 0 {
					results = append(results, text[start:i+1])
					start = -1
				}
			}
		}
	}
	return results
}

// sanitizePathSegment ensures a single path component cannot traverse directories
// or contain path separators while preserving normal filenames.
func sanitizePathSegment(name string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '.', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	cleaned := b.String()
	// Prevent "." or ".." or leading ".." segments.
	cleaned = strings.ReplaceAll(cleaned, "..", "_")
	if cleaned == "." || cleaned == "" {
		return "artifact"
	}
	return cleaned
}
