package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/skills"
	"github.com/spf13/cobra"
)

type initOptions struct {
	TargetDir      string
	DataDir        string
	HomeDir        string // injectable home directory for tests; defaults to os.UserHomeDir()
	SkillsMode     string // local | agy | claude | global | all | none
	MCPMode        string // local | agy | claude | cursor | global | all | none
	MCPTransport   string // stdio | http
	MCPURL         string
	ServePort      int
	NoGitignore    bool
	FastModel      string
	StandardModel  string
	FrontierModel  string
	Runtime        string
	NonInteractive bool
	PromptIn       io.Reader
	PromptOut      io.Writer
}

type initResult struct {
	Initialized      bool                        `json:"initialized"`
	WorkspaceDir     string                      `json:"workspace_dir"`
	DataDir          string                      `json:"data_dir"`
	DBPath           string                      `json:"db_path"`
	ConfigPath       string                      `json:"config_path"`
	ServePort        int                         `json:"serve_port,omitempty"`
	TierAgents       map[string]config.TierAgent `json:"tier_agents,omitempty"`
	RepoRoot         string                      `json:"repo_root,omitempty"`
	BaseCommit       string                      `json:"base_commit,omitempty"`
	GitVersion       string                      `json:"git_version,omitempty"`
	GitignoreUpdated bool                        `json:"gitignore_updated"`
	SkillsInstalled  []string                    `json:"skills_installed,omitempty"`
	MCPConfigured    []string                    `json:"mcp_configured,omitempty"`
	DagBinaryInPath  string                      `json:"dag_binary_in_path,omitempty"`
	Warnings         []string                    `json:"warnings,omitempty"`
}

func cmdInit(gf *globalFlags) *cobra.Command {
	var repo string
	var skillsMode string
	var mcpMode, mcpTransport, mcpURL string
	var servePort int
	var noGitignore bool
	var fastModel, standardModel, frontierModel, runtimeName string
	var nonInteractive bool

	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize .dag workspace, configure tier models, install agent skills, configure MCP, and verify readiness",
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("serve-port") && (servePort < 1 || servePort > 65535) {
				return model.NewValidationError("invalid --serve-port %d (expected 1..65535)", servePort)
			}
			opts := initOptions{
				TargetDir:      repo,
				DataDir:        gf.DataDir,
				SkillsMode:     skillsMode,
				MCPMode:        mcpMode,
				MCPTransport:   mcpTransport,
				MCPURL:         mcpURL,
				ServePort:      servePort,
				NoGitignore:    noGitignore,
				FastModel:      fastModel,
				StandardModel:  standardModel,
				FrontierModel:  frontierModel,
				Runtime:        runtimeName,
				NonInteractive: nonInteractive || gf.JSON || !isInteractiveTerminal(os.Stdin),
				PromptIn:       os.Stdin,
				PromptOut:      os.Stderr,
			}
			res, err := runInit(cmd.Context(), opts)
			if err != nil {
				return err
			}
			printOutput(gf, res, func() {
				fmt.Printf("Initialized dag workspace in %s\n", res.WorkspaceDir)
				fmt.Printf("  State DB:   %s (SQLite WAL verified)\n", res.DBPath)
				fmt.Printf("  Config:     %s\n", res.ConfigPath)
				port := res.ServePort
				if port <= 0 {
					port = config.DefaultServePort
				}
				fmt.Printf("  Serve Port: %d\n", port)
				if len(res.TierAgents) > 0 {
					fmt.Printf("  Tier Models:\n")
					for _, t := range []string{"fast", "standard", "frontier"} {
						a := res.TierAgents[t]
						fmt.Printf("              - %-8s -> %s (%s, ~$%.4f/run)\n", t, a.Model, a.Runtime, a.ShadowUSDPerRun)
					}
				}
				if res.RepoRoot != "" {
					shortSHA := res.BaseCommit
					if len(shortSHA) > 12 {
						shortSHA = shortSHA[:12]
					}
					fmt.Printf("  Git repo:   %s (HEAD %s, %s)\n", res.RepoRoot, shortSHA, res.GitVersion)
					if res.GitignoreUpdated {
						fmt.Printf("  Gitignore:  added .dag/ to %s\n", filepath.Join(res.RepoRoot, ".gitignore"))
					}
				} else {
					fmt.Printf("  Git repo:   none detected (generic non-code DAGs ready)\n")
				}
				if len(res.SkillsInstalled) > 0 {
					fmt.Printf("  Skills:     installed %d skill files:\n", len(res.SkillsInstalled))
					for _, p := range res.SkillsInstalled {
						fmt.Printf("              - %s\n", p)
					}
				}
				if len(res.MCPConfigured) > 0 {
					fmt.Printf("  MCP:        configured %d MCP config file(s):\n", len(res.MCPConfigured))
					for _, p := range res.MCPConfigured {
						fmt.Printf("              - %s\n", p)
					}
				}
				if res.DagBinaryInPath != "" {
					fmt.Printf("  CLI PATH:   %s\n", res.DagBinaryInPath)
				}
				for _, w := range res.Warnings {
					fmt.Printf("  Warning:    %s\n", w)
				}
				fmt.Printf("\nNext: run `dag serve --ui` and open http://127.0.0.1:%d (customize tiers anytime with `dag config edit`)\n", port)
			})
			return nil
		},
	}

	cmd.Flags().StringVar(&repo, "repo", ".", "Target workspace or repository directory")
	cmd.Flags().StringVar(&skillsMode, "skills", "local", "Where to install dag skills: local (.agents/skills + .claude/skills) | agy | claude | global | all | none")
	cmd.Flags().StringVar(&mcpMode, "mcp", "local", "Where to configure dag MCP server: local (.mcp.json + .agents/mcp_config.json) | agy | claude | cursor | global | all | none")
	cmd.Flags().StringVar(&mcpTransport, "mcp-transport", "stdio", "MCP server transport entry format: stdio | http")
	cmd.Flags().StringVar(&mcpURL, "mcp-url", "", "MCP HTTP endpoint URL when --mcp-transport=http (default: http://127.0.0.1:<serve_port>/mcp)")
	cmd.Flags().IntVar(&servePort, "serve-port", 0, "Persist default TCP port for `dag serve` and MCP HTTP URL in .dag/config.json (1..65535)")
	cmd.Flags().BoolVar(&noGitignore, "no-gitignore", false, "Do not add .dag/ to .gitignore")
	cmd.Flags().StringVar(&fastModel, "fast-model", "", "Default model for fast tier (e.g. gemini-4-hydrogen)")
	cmd.Flags().StringVar(&standardModel, "standard-model", "", "Default model for standard tier (e.g. gemini-4-neon)")
	cmd.Flags().StringVar(&frontierModel, "frontier-model", "", "Default model for frontier tier (e.g. gemini-4-neon-high)")
	cmd.Flags().StringVar(&runtimeName, "runtime", "", "Default agent runtime for tiers (default: agy)")
	cmd.Flags().BoolVarP(&nonInteractive, "yes", "y", false, "Skip interactive tier-model prompts and accept defaults/flags")
	cmd.Flags().BoolVar(&nonInteractive, "non-interactive", false, "Alias for --yes")
	return cmd
}

func runInit(ctx context.Context, opts initOptions) (*initResult, error) {
	if opts.ServePort < 0 || opts.ServePort > 65535 {
		return nil, model.NewValidationError("invalid --serve-port %d (expected 1..65535)", opts.ServePort)
	}

	targetDir := opts.TargetDir
	if targetDir == "" {
		var err error
		targetDir, err = os.Getwd()
		if err != nil {
			return nil, err
		}
	}
	absTarget, err := filepath.Abs(targetDir)
	if err != nil {
		return nil, err
	}

	homeDir := opts.HomeDir
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}

	skillDirs, err := resolveSkillTargetDirs(absTarget, homeDir, opts.SkillsMode)
	if err != nil {
		return nil, err
	}
	mcpFiles, err := resolveMCPTargetFiles(absTarget, homeDir, opts.MCPMode)
	if err != nil {
		return nil, err
	}
	if _, err := buildMCPServerEntry(opts.MCPTransport, opts.MCPURL, config.DefaultServePort); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(absTarget, 0o755); err != nil {
		return nil, fmt.Errorf("create target dir: %w", err)
	}

	dataDir := opts.DataDir
	if dataDir == "" {
		dataDir = filepath.Join(absTarget, ".dag")
	} else {
		dataDir, err = filepath.Abs(dataDir)
		if err != nil {
			return nil, err
		}
	}

	dbPath := filepath.Join(dataDir, "dag.db")

	// 1. Initialize and smoke-test SQLite WAL store + artifact store + worktrees dir
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		return nil, fmt.Errorf("initialize SQLite store: %w", err)
	}
	if err := st.WithRead(ctx, func(tx store.ReadTx) error {
		_, err := tx.ListGraphs(ctx)
		return err
	}); err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("verify SQLite store readability: %w", err)
	}
	_ = st.Close()

	if _, err := artifacts.NewStore(dataDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "worktrees"), 0o755); err != nil {
		return nil, err
	}

	// 1b. Load/configure tier agent models and serve port (.dag/config.json)
	cfg, err := config.Load(dataDir)
	if err != nil {
		return nil, err
	}
	if opts.ServePort > 0 {
		cfg.ServePort = opts.ServePort
	}
	if opts.Runtime != "" {
		for k, v := range cfg.TierAgents {
			v.Runtime = opts.Runtime
			cfg.TierAgents[k] = v
		}
	}
	if opts.FastModel != "" {
		a := cfg.TierAgents["fast"]
		a.Model = opts.FastModel
		cfg.TierAgents["fast"] = a
	}
	if opts.StandardModel != "" {
		a := cfg.TierAgents["standard"]
		a.Model = opts.StandardModel
		cfg.TierAgents["standard"] = a
	}
	if opts.FrontierModel != "" {
		a := cfg.TierAgents["frontier"]
		a.Model = opts.FrontierModel
		cfg.TierAgents["frontier"] = a
	}

	allExplicit := opts.FastModel != "" && opts.StandardModel != "" && opts.FrontierModel != ""
	if !opts.NonInteractive && !allExplicit && opts.PromptIn != nil {
		out := opts.PromptOut
		if out == nil {
			out = io.Discard
		}
		if err := promptTierModels(opts.PromptIn, out, cfg); err != nil {
			return nil, fmt.Errorf("prompt tier models: %w", err)
		}
	}
	if err := config.Save(dataDir, cfg); err != nil {
		return nil, err
	}

	res := &initResult{
		Initialized:  true,
		WorkspaceDir: absTarget,
		DataDir:      dataDir,
		DBPath:       dbPath,
		ConfigPath:   config.Path(dataDir),
		ServePort:    cfg.ServePort,
		TierAgents:   cfg.TierAgents,
	}

	// 2. Check Git availability, version (>= 2.38), repo info, and .gitignore hygiene
	if gitVer, ok, warn := checkGitVersion(ctx); ok {
		res.GitVersion = gitVer
		if warn != "" {
			res.Warnings = append(res.Warnings, warn)
		}
		if info, err := gitws.NewManager().ResolveRepo(ctx, absTarget); err == nil {
			res.RepoRoot = info.RepoRoot
			res.BaseCommit = info.BaseCommit
			if !opts.NoGitignore {
				updated, gErr := ensureGitignoreEntry(ctx, info.RepoRoot, ".dag/")
				if gErr != nil {
					res.Warnings = append(res.Warnings, fmt.Sprintf("could not update .gitignore: %v", gErr))
				} else {
					res.GitignoreUpdated = updated
				}
			}
		}
	} else if warn != "" {
		res.Warnings = append(res.Warnings, warn)
	}

	// 3. Install embedded dag skills according to --skills mode
	for _, dir := range skillDirs {
		paths, err := skills.InstallTo(dir)
		if err != nil {
			return nil, err
		}
		res.SkillsInstalled = append(res.SkillsInstalled, paths...)
	}

	// 3b. Auto-configure MCP client config files according to --mcp mode
	if len(mcpFiles) > 0 {
		entry, err := buildMCPServerEntry(opts.MCPTransport, opts.MCPURL, cfg.ServePort)
		if err != nil {
			return nil, err
		}
		for _, fp := range mcpFiles {
			if err := upsertMCPServerConfig(fp, "dag", entry); err != nil {
				return nil, fmt.Errorf("configure MCP file %s: %w", fp, err)
			}
			res.MCPConfigured = append(res.MCPConfigured, fp)
		}
	}

	// 4. Verify `dag` is usable from PATH
	if p, err := exec.LookPath("dag"); err == nil {
		res.DagBinaryInPath = p
	} else {
		exe, _ := os.Executable()
		hint := "dag is not on PATH; symlink it into ~/.local/bin/dag or /usr/local/bin/dag so agents can run `dag` directly"
		if exe != "" {
			hint = fmt.Sprintf("dag is not on PATH; run `ln -sf %s ~/.local/bin/dag` so agents can invoke `dag` directly", exe)
		}
		res.Warnings = append(res.Warnings, hint)
	}

	return res, nil
}

func resolveSkillTargetDirs(workspaceDir, homeDir, mode string) ([]string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "local":
		return []string{
			filepath.Join(workspaceDir, ".agents", "skills"),
			filepath.Join(workspaceDir, ".claude", "skills"),
		}, nil
	case "agy":
		return []string{filepath.Join(workspaceDir, ".agents", "skills")}, nil
	case "claude":
		return []string{filepath.Join(workspaceDir, ".claude", "skills")}, nil
	case "global":
		if homeDir == "" {
			return nil, model.NewValidationError("cannot determine home directory for --skills global")
		}
		return []string{
			filepath.Join(homeDir, ".gemini", "config", "skills"),
			filepath.Join(homeDir, ".claude", "skills"),
		}, nil
	case "all":
		dirs := []string{
			filepath.Join(workspaceDir, ".agents", "skills"),
			filepath.Join(workspaceDir, ".claude", "skills"),
		}
		if homeDir != "" {
			dirs = append(dirs,
				filepath.Join(homeDir, ".gemini", "config", "skills"),
				filepath.Join(homeDir, ".claude", "skills"),
			)
		}
		return dirs, nil
	case "none":
		return nil, nil
	default:
		return nil, model.NewValidationError("invalid --skills mode %q (expected local|agy|claude|global|all|none)", mode)
	}
}

func resolveMCPTargetFiles(workspaceDir, homeDir, mode string) ([]string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "local":
		return []string{
			filepath.Join(workspaceDir, ".mcp.json"),
			filepath.Join(workspaceDir, ".agents", "mcp_config.json"),
		}, nil
	case "agy":
		return []string{filepath.Join(workspaceDir, ".agents", "mcp_config.json")}, nil
	case "claude":
		return []string{filepath.Join(workspaceDir, ".mcp.json")}, nil
	case "cursor":
		return []string{filepath.Join(workspaceDir, ".cursor", "mcp.json")}, nil
	case "global":
		if homeDir == "" {
			return nil, model.NewValidationError("cannot determine home directory for --mcp global")
		}
		return []string{
			filepath.Join(homeDir, ".gemini", "config", "mcp_config.json"),
			filepath.Join(homeDir, ".claude.json"),
		}, nil
	case "all":
		files := []string{
			filepath.Join(workspaceDir, ".mcp.json"),
			filepath.Join(workspaceDir, ".agents", "mcp_config.json"),
			filepath.Join(workspaceDir, ".cursor", "mcp.json"),
		}
		if homeDir != "" {
			files = append(files,
				filepath.Join(homeDir, ".gemini", "config", "mcp_config.json"),
				filepath.Join(homeDir, ".claude.json"),
			)
		}
		return files, nil
	case "none":
		return nil, nil
	default:
		return nil, model.NewValidationError("invalid --mcp mode %q (expected local|agy|claude|cursor|global|all|none)", mode)
	}
}

func buildMCPServerEntry(transport, mcpURL string, servePort int) (map[string]any, error) {
	switch strings.ToLower(strings.TrimSpace(transport)) {
	case "", "stdio":
		return map[string]any{
			"command": "dag",
			"args":    []string{"mcp"},
		}, nil
	case "http":
		u := strings.TrimSpace(mcpURL)
		if u == "" {
			p := servePort
			if p <= 0 {
				p = config.DefaultServePort
			}
			u = fmt.Sprintf("http://127.0.0.1:%d/mcp", p)
		}
		return map[string]any{
			"url": u,
		}, nil
	default:
		return nil, model.NewValidationError("invalid --mcp-transport %q (expected stdio|http)", transport)
	}
}

func upsertMCPServerConfig(filePath, serverName string, entry map[string]any) error {
	var perm os.FileMode = 0o644
	doc := make(map[string]any)

	if fi, err := os.Stat(filePath); err == nil {
		perm = fi.Mode().Perm()
		raw, err := os.ReadFile(filePath)
		if err != nil {
			return fmt.Errorf("read %s: %w", filePath, err)
		}
		if strings.TrimSpace(string(raw)) != "" {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			if err := dec.Decode(&doc); err != nil {
				return fmt.Errorf("parse existing JSON in %s: %w", filePath, err)
			}
			if doc == nil {
				doc = make(map[string]any)
			}
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat %s: %w", filePath, err)
	}

	var servers map[string]any
	if existing, ok := doc["mcpServers"]; ok && existing != nil {
		m, ok := existing.(map[string]any)
		if !ok {
			return fmt.Errorf("existing mcpServers in %s is not a JSON object", filePath)
		}
		servers = m
	} else {
		servers = make(map[string]any)
	}

	servers[serverName] = entry
	doc["mcpServers"] = servers

	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create dir %s: %w", dir, err)
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return fmt.Errorf("encode JSON for %s: %w", filePath, err)
	}

	tmp, err := os.CreateTemp(dir, ".mcp-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(buf.Bytes()); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file for %s: %w", filePath, err)
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file for %s: %w", filePath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file for %s: %w", filePath, err)
	}
	if err := os.Rename(tmpPath, filePath); err != nil {
		return fmt.Errorf("replace %s: %w", filePath, err)
	}
	cleanup = false
	return nil
}

var gitVerRe = regexp.MustCompile(`(\d+)\.(\d+)`)

func checkGitVersion(ctx context.Context) (version string, ok bool, warning string) {
	out, err := exec.CommandContext(ctx, "git", "--version").Output()
	if err != nil {
		return "", false, "git not found on PATH (code/merge worktree nodes require git >= 2.38)"
	}
	v := strings.TrimSpace(string(out))
	if m := gitVerRe.FindStringSubmatch(v); len(m) == 3 {
		maj, _ := strconv.Atoi(m[1])
		minV, _ := strconv.Atoi(m[2])
		if maj < 2 || (maj == 2 && minV < 38) {
			return v, true, fmt.Sprintf("%s is older than 2.38; upgrade git for zero-token `git merge-tree --write-tree`", v)
		}
	}
	return v, true, ""
}

func ensureGitignoreEntry(ctx context.Context, repoRoot, entry string) (bool, error) {
	// If git already ignores .dag (via .gitignore or global gitignore), leave .gitignore untouched
	chk := exec.CommandContext(ctx, "git", "-C", repoRoot, "check-ignore", "-q", ".dag")
	if err := chk.Run(); err == nil {
		return false, nil
	}

	gitignorePath := filepath.Join(repoRoot, ".gitignore")
	existing, err := os.ReadFile(gitignorePath)
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	for _, line := range strings.Split(string(existing), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == ".dag" || trimmed == ".dag/" || trimmed == "/.dag" || trimmed == "/.dag/" {
			return false, nil
		}
	}

	var sb strings.Builder
	sb.Write(existing)
	if len(existing) > 0 && existing[len(existing)-1] != '\n' {
		sb.WriteByte('\n')
	}
	sb.WriteString(entry)
	sb.WriteByte('\n')

	if err := os.WriteFile(gitignorePath, []byte(sb.String()), 0o644); err != nil {
		return false, err
	}
	return true, nil
}
