package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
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

func readJSONMap(t *testing.T, path string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var m map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decode %s: %v\n%s", path, err, string(raw))
	}
	return m
}

func assertDagStdioEntry(t *testing.T, path string) {
	t.Helper()
	doc := readJSONMap(t, path)
	servers, ok := doc["mcpServers"].(map[string]any)
	if !ok {
		t.Fatalf("%s: expected mcpServers object, got %#v", path, doc["mcpServers"])
	}
	dagEntry, ok := servers["dag"].(map[string]any)
	if !ok {
		t.Fatalf("%s: expected mcpServers.dag object, got %#v", path, servers["dag"])
	}
	if dagEntry["command"] != "dag" {
		t.Fatalf("%s: expected command=dag, got %#v", path, dagEntry["command"])
	}
	args, ok := dagEntry["args"].([]any)
	if !ok || len(args) != 1 || args[0] != "mcp" {
		t.Fatalf("%s: expected args=[mcp], got %#v", path, dagEntry["args"])
	}
}

func assertDagHTTPEntry(t *testing.T, path, wantURL string) {
	t.Helper()
	doc := readJSONMap(t, path)
	servers, ok := doc["mcpServers"].(map[string]any)
	if !ok {
		t.Fatalf("%s: expected mcpServers object, got %#v", path, doc["mcpServers"])
	}
	dagEntry, ok := servers["dag"].(map[string]any)
	if !ok {
		t.Fatalf("%s: expected mcpServers.dag object, got %#v", path, servers["dag"])
	}
	if dagEntry["url"] != wantURL {
		t.Fatalf("%s: expected url=%q, got %#v", path, wantURL, dagEntry["url"])
	}
	if _, hasCmd := dagEntry["command"]; hasCmd {
		t.Fatalf("%s: unexpected command field in http transport entry: %#v", path, dagEntry)
	}
}

func TestRunInitMCPModes(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name      string
		mode      string
		wantFiles func(ws, home string) []string
	}{
		{
			name: "default_local",
			mode: "",
			wantFiles: func(ws, _ string) []string {
				return []string{
					filepath.Join(ws, ".mcp.json"),
					filepath.Join(ws, ".agents", "mcp_config.json"),
				}
			},
		},
		{
			name: "local",
			mode: "local",
			wantFiles: func(ws, _ string) []string {
				return []string{
					filepath.Join(ws, ".mcp.json"),
					filepath.Join(ws, ".agents", "mcp_config.json"),
				}
			},
		},
		{
			name: "agy",
			mode: "agy",
			wantFiles: func(ws, _ string) []string {
				return []string{filepath.Join(ws, ".agents", "mcp_config.json")}
			},
		},
		{
			name: "claude",
			mode: "claude",
			wantFiles: func(ws, _ string) []string {
				return []string{filepath.Join(ws, ".mcp.json")}
			},
		},
		{
			name: "cursor",
			mode: "cursor",
			wantFiles: func(ws, _ string) []string {
				return []string{filepath.Join(ws, ".cursor", "mcp.json")}
			},
		},
		{
			name: "global",
			mode: "global",
			wantFiles: func(_, home string) []string {
				return []string{
					filepath.Join(home, ".gemini", "config", "mcp_config.json"),
					filepath.Join(home, ".claude.json"),
				}
			},
		},
		{
			name: "all",
			mode: "all",
			wantFiles: func(ws, home string) []string {
				return []string{
					filepath.Join(ws, ".mcp.json"),
					filepath.Join(ws, ".agents", "mcp_config.json"),
					filepath.Join(ws, ".cursor", "mcp.json"),
					filepath.Join(home, ".gemini", "config", "mcp_config.json"),
					filepath.Join(home, ".claude.json"),
				}
			},
		},
		{
			name: "none",
			mode: "none",
			wantFiles: func(_, _ string) []string {
				return nil
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ws := t.TempDir()
			home := t.TempDir()

			res, err := runInit(ctx, initOptions{
				TargetDir:      ws,
				HomeDir:        home,
				SkillsMode:     "none",
				MCPMode:        tc.mode,
				NoGitignore:    true,
				NonInteractive: true,
			})
			if err != nil {
				t.Fatalf("runInit(mode=%q): %v", tc.mode, err)
			}

			want := tc.wantFiles(ws, home)
			if len(res.MCPConfigured) != len(want) {
				t.Fatalf("expected %d configured MCP files (%v), got %d (%v)", len(want), want, len(res.MCPConfigured), res.MCPConfigured)
			}
			for i, w := range want {
				if res.MCPConfigured[i] != w {
					t.Fatalf("MCPConfigured[%d] = %q, want %q", i, res.MCPConfigured[i], w)
				}
				assertDagStdioEntry(t, w)
			}
		})
	}
}

func TestRunInitMCPHTTPTransportUsesServePortAndCustomURL(t *testing.T) {
	ctx := context.Background()

	// 1. Default HTTP URL resolves to config.DefaultServePort (7474)
	ws1 := t.TempDir()
	res1, err := runInit(ctx, initOptions{
		TargetDir:      ws1,
		HomeDir:        t.TempDir(),
		SkillsMode:     "none",
		MCPMode:        "claude",
		MCPTransport:   "http",
		NoGitignore:    true,
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("runInit default http: %v", err)
	}
	if res1.ServePort != config.DefaultServePort {
		t.Fatalf("expected ServePort=%d, got %d", config.DefaultServePort, res1.ServePort)
	}
	assertDagHTTPEntry(t, filepath.Join(ws1, ".mcp.json"), "http://127.0.0.1:7474/mcp")

	// 2. --serve-port persists to config.json and flows into default --mcp-url
	ws2 := t.TempDir()
	res2, err := runInit(ctx, initOptions{
		TargetDir:      ws2,
		HomeDir:        t.TempDir(),
		SkillsMode:     "none",
		MCPMode:        "cursor",
		MCPTransport:   "http",
		ServePort:      8484,
		NoGitignore:    true,
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("runInit custom serve_port http: %v", err)
	}
	if res2.ServePort != 8484 {
		t.Fatalf("expected ServePort=8484, got %d", res2.ServePort)
	}
	loaded, err := config.Load(res2.DataDir)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if loaded.ServePort != 8484 {
		t.Fatalf("expected persisted serve_port=8484, got %d", loaded.ServePort)
	}
	assertDagHTTPEntry(t, filepath.Join(ws2, ".cursor", "mcp.json"), "http://127.0.0.1:8484/mcp")

	// 3. Re-running init without ServePort preserves existing config.json serve_port for HTTP URL
	res2b, err := runInit(ctx, initOptions{
		TargetDir:      ws2,
		HomeDir:        t.TempDir(),
		SkillsMode:     "none",
		MCPMode:        "agy",
		MCPTransport:   "http",
		NoGitignore:    true,
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("runInit second http: %v", err)
	}
	if res2b.ServePort != 8484 {
		t.Fatalf("expected preserved ServePort=8484, got %d", res2b.ServePort)
	}
	assertDagHTTPEntry(t, filepath.Join(ws2, ".agents", "mcp_config.json"), "http://127.0.0.1:8484/mcp")

	// 4. Explicit --mcp-url overrides serve_port default
	ws3 := t.TempDir()
	_, err = runInit(ctx, initOptions{
		TargetDir:      ws3,
		HomeDir:        t.TempDir(),
		SkillsMode:     "none",
		MCPMode:        "claude",
		MCPTransport:   "http",
		MCPURL:         "http://10.0.0.5:9000/mcp",
		ServePort:      8484,
		NoGitignore:    true,
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("runInit explicit mcp-url: %v", err)
	}
	assertDagHTTPEntry(t, filepath.Join(ws3, ".mcp.json"), "http://10.0.0.5:9000/mcp")
}

func TestRunInitMCPPreservesExistingGlobalConfigKeys(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	home := t.TempDir()

	// Seed ~/.claude.json with realistic top-level keys, nested structures, and a sibling MCP server
	claudePath := filepath.Join(home, ".claude.json")
	claudeSeed := `{
  "numStartups": 42,
  "installMethod": "native",
  "oauthAccount": {
    "email": "user@example.com",
    "orgId": "org_123"
  },
  "projects": {
    "/work/repo": {
      "allowedTools": ["Bash"]
    }
  },
  "mcpServers": {
    "github": {
      "command": "gh-mcp",
      "args": ["serve"]
    }
  }
}
`
	if err := os.WriteFile(claudePath, []byte(claudeSeed), 0o600); err != nil {
		t.Fatal(err)
	}

	// Seed ~/.gemini/config/mcp_config.json with top-level key and sibling MCP server
	geminiPath := filepath.Join(home, ".gemini", "config", "mcp_config.json")
	if err := os.MkdirAll(filepath.Dir(geminiPath), 0o755); err != nil {
		t.Fatal(err)
	}
	geminiSeed := `{
  "version": 1,
  "mcpServers": {
    "filesystem": {
      "command": "npx",
      "args": ["-y", "@modelcontextprotocol/server-filesystem"]
    }
  }
}
`
	if err := os.WriteFile(geminiPath, []byte(geminiSeed), 0o644); err != nil {
		t.Fatal(err)
	}

	res, err := runInit(ctx, initOptions{
		TargetDir:      ws,
		HomeDir:        home,
		SkillsMode:     "none",
		MCPMode:        "global",
		MCPTransport:   "stdio",
		NoGitignore:    true,
		NonInteractive: true,
	})
	if err != nil {
		t.Fatalf("runInit global: %v", err)
	}
	if len(res.MCPConfigured) != 2 {
		t.Fatalf("expected 2 global MCP files configured, got %v", res.MCPConfigured)
	}

	// Verify ~/.claude.json preserved all top-level keys, sibling server, and permissions
	fi, err := os.Stat(claudePath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected ~/.claude.json mode 0600 preserved, got %04o", fi.Mode().Perm())
	}
	claudeDoc := readJSONMap(t, claudePath)
	if num, ok := claudeDoc["numStartups"].(json.Number); !ok || num.String() != "42" {
		t.Fatalf("expected numStartups=42 preserved, got %#v", claudeDoc["numStartups"])
	}
	if claudeDoc["installMethod"] != "native" {
		t.Fatalf("expected installMethod=native preserved, got %#v", claudeDoc["installMethod"])
	}
	if _, ok := claudeDoc["oauthAccount"].(map[string]any); !ok {
		t.Fatalf("expected oauthAccount preserved, got %#v", claudeDoc["oauthAccount"])
	}
	if _, ok := claudeDoc["projects"].(map[string]any); !ok {
		t.Fatalf("expected projects preserved, got %#v", claudeDoc["projects"])
	}
	claudeServers := claudeDoc["mcpServers"].(map[string]any)
	if _, ok := claudeServers["github"].(map[string]any); !ok {
		t.Fatalf("expected sibling mcpServers.github preserved, got %#v", claudeServers)
	}
	assertDagStdioEntry(t, claudePath)

	// Verify ~/.gemini/config/mcp_config.json preserved version + sibling filesystem server + added dag
	geminiDoc := readJSONMap(t, geminiPath)
	if ver, ok := geminiDoc["version"].(json.Number); !ok || ver.String() != "1" {
		t.Fatalf("expected version=1 preserved, got %#v", geminiDoc["version"])
	}
	geminiServers := geminiDoc["mcpServers"].(map[string]any)
	if _, ok := geminiServers["filesystem"].(map[string]any); !ok {
		t.Fatalf("expected sibling mcpServers.filesystem preserved, got %#v", geminiServers)
	}
	assertDagStdioEntry(t, geminiPath)
}

func TestRunInitMCPValidationErrors(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name string
		opts initOptions
	}{
		{
			name: "invalid_mcp_mode",
			opts: initOptions{
				SkillsMode:     "none",
				MCPMode:        "vscode",
				NoGitignore:    true,
				NonInteractive: true,
			},
		},
		{
			name: "invalid_mcp_transport",
			opts: initOptions{
				SkillsMode:     "none",
				MCPMode:        "local",
				MCPTransport:   "grpc",
				NoGitignore:    true,
				NonInteractive: true,
			},
		},
		{
			name: "invalid_serve_port_negative",
			opts: initOptions{
				SkillsMode:     "none",
				MCPMode:        "none",
				ServePort:      -5,
				NoGitignore:    true,
				NonInteractive: true,
			},
		},
		{
			name: "invalid_serve_port_too_high",
			opts: initOptions{
				SkillsMode:     "none",
				MCPMode:        "none",
				ServePort:      70000,
				NoGitignore:    true,
				NonInteractive: true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.opts.TargetDir = t.TempDir()
			tc.opts.HomeDir = t.TempDir()
			_, err := runInit(ctx, tc.opts)
			if err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
			var vErr *model.ValidationError
			if !errors.As(err, &vErr) {
				t.Fatalf("expected *model.ValidationError for %s, got %T: %v", tc.name, err, err)
			}
		})
	}
}

func TestUpsertMCPServerConfigRejectsCorruptJSON(t *testing.T) {
	p := filepath.Join(t.TempDir(), "broken.json")
	original := "{not valid json"
	if err := os.WriteFile(p, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	err := upsertMCPServerConfig(p, "dag", map[string]any{"command": "dag", "args": []string{"mcp"}})
	if err == nil {
		t.Fatalf("expected error on corrupt JSON file")
	}
	got, _ := os.ReadFile(p)
	if string(got) != original {
		t.Fatalf("expected corrupt file to remain untouched, got %q", string(got))
	}
}
