package verify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/santhosh-tekuri/jsonschema/v5"
)

const maxOutputTailBytes = 8192

// RunInput bundles all context needed to evaluate deterministic gates for a node attempt.
type RunInput struct {
	Contract     model.Contract
	WorkDir      string
	ChangedFiles []string
	Artifacts    map[string]model.Artifact // output name -> artifact
	BlobStore    *artifacts.Store
}

// RunResult summarizes the outcome of all deterministic gates.
type RunResult struct {
	Passed  bool
	Results []model.GateResult
}

// Runner executes deterministic verification gates.
type Runner struct{}

func NewRunner() *Runner {
	return &Runner{}
}

// Run executes all configured deterministic gates (plus implicit output schema/required checks).
func (r *Runner) Run(ctx context.Context, in RunInput) RunResult {
	res := RunResult{Passed: true, Results: make([]model.GateResult, 0)}

	// 1. Check required outputs are present
	for _, outSpec := range in.Contract.Outputs {
		if outSpec.IsRequired() {
			if _, ok := in.Artifacts[outSpec.Name]; !ok {
				res.Passed = false
				res.Results = append(res.Results, model.GateResult{
					GateID: fmt.Sprintf("required-output:%s", outSpec.Name),
					Type:   "required_output",
					Passed: false,
					Error:  fmt.Sprintf("missing required output artifact %q", outSpec.Name),
				})
			}
		}
	}

	// Track which outputs already have an explicit json_schema gate
	coveredSchemas := make(map[string]bool)

	// 2. Execute configured deterministic gates
	for _, g := range in.Contract.Verification.Deterministic {
		start := time.Now()
		var gr model.GateResult
		switch g.Type {
		case "diff_scope":
			gr = r.runDiffScope(g, in)
		case "cmd":
			gr = r.runCmd(ctx, g, in)
		case "json_schema":
			coveredSchemas[g.TargetOutput] = true
			gr = r.runJSONSchema(g, in)
		case "file_exists":
			gr = r.runFileExists(g, in)
		default:
			gr = model.GateResult{
				GateID: g.ID,
				Type:   g.Type,
				Passed: false,
				Error:  fmt.Sprintf("unsupported deterministic gate type %q", g.Type),
			}
		}
		gr.DurationMs = time.Since(start).Milliseconds()
		if !gr.Passed {
			res.Passed = false
		}
		res.Results = append(res.Results, gr)
	}

	// 3. Enforce implicit output JSON schemas if declared on outputs[] without an explicit gate
	for _, outSpec := range in.Contract.Outputs {
		if len(outSpec.JSONSchema) > 0 && !coveredSchemas[outSpec.Name] {
			if _, ok := in.Artifacts[outSpec.Name]; ok {
				start := time.Now()
				g := model.DeterministicGate{
					ID:           fmt.Sprintf("output-schema:%s", outSpec.Name),
					Type:         "json_schema",
					TargetOutput: outSpec.Name,
					JSONSchema:   outSpec.JSONSchema,
				}
				gr := r.runJSONSchema(g, in)
				gr.DurationMs = time.Since(start).Milliseconds()
				if !gr.Passed {
					res.Passed = false
				}
				res.Results = append(res.Results, gr)
			}
		}
	}

	return res
}

func (r *Runner) runDiffScope(g model.DeterministicGate, in RunInput) model.GateResult {
	allowed := g.AllowedPaths
	if len(allowed) == 0 && in.Contract.CodeWorkspace != nil {
		allowed = in.Contract.CodeWorkspace.WriteScope
	}
	gr := model.GateResult{
		GateID: g.ID,
		Type:   g.Type,
		Passed: true,
	}
	if len(allowed) == 0 {
		return gr
	}
	var violations []string
	for _, f := range in.ChangedFiles {
		if !model.MatchAnyGlob(f, allowed) {
			violations = append(violations, f)
		}
	}
	if len(violations) > 0 {
		gr.Passed = false
		gr.Violations = violations
		gr.Error = fmt.Sprintf("files modified outside write_scope: %s", strings.Join(violations, ", "))
	}
	return gr
}

func (r *Runner) runCmd(ctx context.Context, g model.DeterministicGate, in RunInput) model.GateResult {
	gr := model.GateResult{
		GateID: g.ID,
		Type:   g.Type,
	}
	if strings.TrimSpace(g.Cmd) == "" {
		gr.Error = "cmd gate has empty command"
		return gr
	}
	timeout := time.Duration(g.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var cmd *exec.Cmd
	if runtime.GOOS == "windows" {
		cmd = exec.CommandContext(cctx, "cmd", "/C", g.Cmd)
	} else {
		cmd = exec.CommandContext(cctx, "sh", "-c", g.Cmd)
	}
	if in.WorkDir != "" {
		cmd.Dir = in.WorkDir
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	gr.StdoutTail = tailString(stdout.String(), maxOutputTailBytes)
	gr.StderrTail = tailString(stderr.String(), maxOutputTailBytes)

	if err != nil {
		gr.Passed = false
		if exitErr, ok := err.(*exec.ExitError); ok {
			gr.ExitCode = exitErr.ExitCode()
		} else {
			gr.ExitCode = -1
		}
		if cctx.Err() == context.DeadlineExceeded {
			gr.Error = fmt.Sprintf("command timed out after %s", timeout)
		} else {
			gr.Error = err.Error()
		}
		return gr
	}

	gr.Passed = true
	gr.ExitCode = 0
	return gr
}

func (r *Runner) runJSONSchema(g model.DeterministicGate, in RunInput) model.GateResult {
	gr := model.GateResult{
		GateID: g.ID,
		Type:   g.Type,
	}
	art, ok := in.Artifacts[g.TargetOutput]
	if !ok {
		gr.Error = fmt.Sprintf("target output artifact %q not found", g.TargetOutput)
		return gr
	}

	schemaMap := g.JSONSchema
	if len(schemaMap) == 0 {
		if outSpec, ok := in.Contract.OutputByName(g.TargetOutput); ok {
			schemaMap = outSpec.JSONSchema
		}
	}
	if len(schemaMap) == 0 {
		gr.Error = fmt.Sprintf("no json_schema defined for gate %q / output %q", g.ID, g.TargetOutput)
		return gr
	}

	if in.BlobStore == nil {
		gr.Error = "artifact blob store unavailable"
		return gr
	}
	raw, err := in.BlobStore.GetBytes(art.ArtifactID)
	if err != nil {
		gr.Error = fmt.Sprintf("read artifact %q (%s): %v", g.TargetOutput, art.ArtifactID, err)
		return gr
	}

	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		gr.Error = fmt.Sprintf("artifact %q is not valid JSON: %v", g.TargetOutput, err)
		return gr
	}

	schemaBytes, err := json.Marshal(schemaMap)
	if err != nil {
		gr.Error = fmt.Sprintf("marshal json schema: %v", err)
		return gr
	}
	compiler := jsonschema.NewCompiler()
	schemaURL := fmt.Sprintf("mem://dag/%s.json", g.ID)
	if err := compiler.AddResource(schemaURL, bytes.NewReader(schemaBytes)); err != nil {
		gr.Error = fmt.Sprintf("load json schema: %v", err)
		return gr
	}
	compiled, err := compiler.Compile(schemaURL)
	if err != nil {
		gr.Error = fmt.Sprintf("compile json schema: %v", err)
		return gr
	}
	if err := compiled.Validate(doc); err != nil {
		gr.Error = fmt.Sprintf("json schema validation failed: %v", err)
		return gr
	}

	gr.Passed = true
	return gr
}

func (r *Runner) runFileExists(g model.DeterministicGate, in RunInput) model.GateResult {
	gr := model.GateResult{
		GateID: g.ID,
		Type:   g.Type,
	}
	if strings.TrimSpace(g.Path) == "" {
		gr.Error = "file_exists gate requires path"
		return gr
	}
	target := g.Path
	if !filepath.IsAbs(target) && in.WorkDir != "" {
		target = filepath.Join(in.WorkDir, target)
	}
	if _, err := os.Stat(target); err != nil {
		gr.Error = fmt.Sprintf("file %q does not exist: %v", g.Path, err)
		return gr
	}
	gr.Passed = true
	return gr
}

func tailString(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	return s[len(s)-maxBytes:]
}
