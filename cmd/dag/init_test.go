package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/config"
)

func TestRunInitSetsUpWorkspaceSkillsAndGitignore(t *testing.T) {
	ctx := context.Background()
	repoDir := filepath.Join(t.TempDir(), "myproj")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=tester", "GIT_AUTHOR_EMAIL=t@local",
			"GIT_COMMITTER_NAME=tester", "GIT_COMMITTER_EMAIL=t@local",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "-A")
	runGit("commit", "-m", "init")

	res, err := runInit(ctx, initOptions{
		TargetDir:  repoDir,
		SkillsMode: "local",
	})
	if err != nil {
		t.Fatalf("runInit: %v", err)
	}
	if !res.Initialized || res.RepoRoot == "" || res.BaseCommit == "" {
		t.Fatalf("expected initialized git workspace, got %+v", res)
	}
	if !res.GitignoreUpdated {
		t.Fatalf("expected .gitignore to be updated with .dag/")
	}
	gi, err := os.ReadFile(filepath.Join(repoDir, ".gitignore"))
	if err != nil || !strings.Contains(string(gi), ".dag/") {
		t.Fatalf("expected .dag/ in .gitignore, got %q (err=%v)", string(gi), err)
	}

	// Verify 6 skill files installed (3 for .agents/skills, 3 for .claude/skills)
	if len(res.SkillsInstalled) != 6 {
		t.Fatalf("expected 6 installed skill files, got %d: %v", len(res.SkillsInstalled), res.SkillsInstalled)
	}
	for _, p := range res.SkillsInstalled {
		raw, err := os.ReadFile(p)
		if err != nil || !strings.Contains(string(raw), "name: dag-") {
			t.Fatalf("expected valid SKILL.md at %s, got err=%v", p, err)
		}
	}

	// Running init a second time should be idempotent (not re-modify .gitignore)
	res2, err := runInit(ctx, initOptions{
		TargetDir:      repoDir,
		SkillsMode:     "local",
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("second runInit: %v", err)
	}
	if res2.GitignoreUpdated {
		t.Fatalf("expected second runInit not to duplicate .dag/ in .gitignore")
	}
}

func TestRunInitInteractiveTierModelPrompts(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// Simulate user entering custom fast & standard models and pressing Enter for frontier default
	in := strings.NewReader("hydrogen-fast\nneon-std\n\n")
	var out bytes.Buffer

	res, err := runInit(ctx, initOptions{
		TargetDir:      dir,
		SkillsMode:     "none",
		NoGitignore:    true,
		NonInteractive: false,
		PromptIn:       in,
		PromptOut:      &out,
	})
	if err != nil {
		t.Fatalf("interactive runInit: %v", err)
	}
	if res.TierAgents["fast"].Model != "hydrogen-fast" {
		t.Fatalf("expected fast=hydrogen-fast, got %+v", res.TierAgents["fast"])
	}
	if res.TierAgents["standard"].Model != "neon-std" {
		t.Fatalf("expected standard=neon-std, got %+v", res.TierAgents["standard"])
	}
	if res.TierAgents["frontier"].Model != "gemini-4-neon-high" {
		t.Fatalf("expected frontier default gemini-4-neon-high, got %+v", res.TierAgents["frontier"])
	}

	loaded, err := config.Load(res.DataDir)
	if err != nil {
		t.Fatalf("load saved config: %v", err)
	}
	if loaded.TierAgents["fast"].Model != "hydrogen-fast" || loaded.TierAgents["standard"].Model != "neon-std" {
		t.Fatalf("expected persisted tier models, got %+v", loaded.TierAgents)
	}
}
