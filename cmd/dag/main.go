package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/liviumuraru/dag/internal/artifacts"
	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/engine"
	"github.com/liviumuraru/dag/internal/gitws"
	"github.com/liviumuraru/dag/internal/mcp"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/router"
	"github.com/liviumuraru/dag/internal/server"
	"github.com/liviumuraru/dag/internal/store"
	"github.com/liviumuraru/dag/internal/verify"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

type globalFlags struct {
	DataDir string
	Addr    string
	Token   string
	JSON    bool
}

type runtimeCtx struct {
	dataDir string
	repoDir string
	client  *client.Client
	store   *store.SQLiteStore
	engine  *engine.Engine
	router  *router.Router
}

func (rc *runtimeCtx) Close() {
	if rc != nil && rc.store != nil {
		_ = rc.store.Close()
	}
}

func main() {
	var gf globalFlags

	root := &cobra.Command{
		Use:           "dag",
		Short:         "DAG Swarm Orchestrator — local-first coordination fabric for autonomous agent swarms",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&gf.DataDir, "data-dir", "", "Path to .dag state directory (auto-discovered by default)")
	root.PersistentFlags().StringVar(&gf.Addr, "addr", "", "Daemon HTTP address (defaults to auto-discovered .dag/daemon.json)")
	root.PersistentFlags().StringVar(&gf.Token, "token", "", "Optional bearer token for remote daemon")
	root.PersistentFlags().BoolVar(&gf.JSON, "json", false, "Emit machine-readable JSON output")

	root.AddCommand(
		cmdInit(&gf),
		cmdConfig(&gf),
		cmdServe(&gf),
		cmdMCP(&gf),
		cmdRun(&gf),
		cmdRunWorker(&gf),
		cmdPlan(&gf),
		cmdStatus(&gf),
		cmdInspect(&gf),
		cmdVersions(&gf),
		cmdMutate(&gf),
		cmdSplit(&gf),
		cmdInvalidate(&gf),
		cmdPause(&gf),
		cmdResume(&gf),
		cmdApprove(&gf),
		cmdReject(&gf),
		cmdGit(&gf),
		cmdClaim(&gf),
		cmdHeartbeat(&gf),
		cmdArtifact(&gf),
		cmdSubmit(&gf),
		cmdVerifyReport(&gf),
		cmdFail(&gf),
	)

	if err := root.Execute(); err != nil {
		code := exitCodeForErr(err)
		if gf.JSON {
			b, _ := json.Marshal(errorEnvelope(err, code))
			fmt.Fprintln(os.Stderr, string(b))
		} else {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
		}
		os.Exit(code)
	}
}

func exitCodeForErr(err error) int {
	var vErr *model.ValidationError
	if errors.As(err, &vErr) {
		return 2
	}
	var lErr *model.LeaseRevokedError
	if errors.As(err, &lErr) {
		return 5
	}
	var cErr *model.ConflictError
	if errors.As(err, &cErr) {
		return 3
	}
	var nwErr *model.NoWorkError
	if errors.As(err, &nwErr) {
		return 4
	}
	return 1
}

func errorEnvelope(err error, code int) map[string]any {
	env := map[string]any{
		"error":     err.Error(),
		"exit_code": code,
	}
	var cErr *model.ConflictError
	if errors.As(err, &cErr) {
		env["code"] = cErr.Code
		env["current_version"] = cErr.CurrentVersion
		env["missing_events"] = cErr.MissingEvents
	}
	var lErr *model.LeaseRevokedError
	if errors.As(err, &lErr) {
		env["code"] = "LEASE_REVOKED"
		env["lease_id"] = lErr.LeaseID
	}
	return env
}

func resolveDataDir(explicit string) (string, string) {
	if explicit != "" {
		abs, _ := filepath.Abs(explicit)
		return abs, filepath.Dir(abs)
	}
	if envDir := os.Getenv("DAG_DATA_DIR"); envDir != "" {
		abs, _ := filepath.Abs(envDir)
		return abs, filepath.Dir(abs)
	}
	cwd, _ := os.Getwd()
	dir := cwd
	for {
		cand := filepath.Join(dir, ".dag")
		if info, err := os.Stat(cand); err == nil && info.IsDir() {
			return cand, dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return filepath.Join(cwd, ".dag"), cwd
}

func openRuntime(ctx context.Context, gf *globalFlags, forceLocal bool) (*runtimeCtx, error) {
	dataDir, repoDir := resolveDataDir(gf.DataDir)
	rc := &runtimeCtx{dataDir: dataDir, repoDir: repoDir}

	if !forceLocal {
		if c := client.Discover(ctx, dataDir, gf.Addr, gf.Token); c != nil {
			rc.client = c
			return rc, nil
		}
	}

	// Direct SQLite fallback (or local daemon startup)
	st, err := store.OpenSQLite(filepath.Join(dataDir, "dag.db"))
	if err != nil {
		return nil, err
	}
	blobs, err := artifacts.NewStore(dataDir)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	eng := engine.New(st, blobs, gitws.NewManager(), verify.NewRunner(), dataDir)
	rtr := router.New(eng)
	rc.store = st
	rc.engine = eng
	rc.router = rtr
	return rc, nil
}

func printOutput(gf *globalFlags, v any, humanFn func()) {
	if gf.JSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(v)
		return
	}
	if humanFn != nil {
		humanFn()
	} else {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(v)
	}
}

// --- Lifecycle & Daemon Commands ---
// cmdInit is defined in init.go.

func resolveServeAddr(addrFlag string, addrChanged bool, portFlag int, portChanged bool, cfgServePort int) (string, error) {
	if portChanged {
		if portFlag < 1 || portFlag > 65535 {
			return "", model.NewValidationError("invalid --port %d (expected 1..65535)", portFlag)
		}
	}

	switch {
	case addrChanged && !portChanged:
		trimmed := strings.TrimSpace(addrFlag)
		if trimmed == "" {
			return "", model.NewValidationError("--addr cannot be empty")
		}
		return trimmed, nil
	case portChanged && !addrChanged:
		return fmt.Sprintf("127.0.0.1:%d", portFlag), nil
	case addrChanged && portChanged:
		trimmed := strings.TrimSpace(addrFlag)
		if trimmed == "" {
			return fmt.Sprintf("127.0.0.1:%d", portFlag), nil
		}
		host, _, err := net.SplitHostPort(trimmed)
		if err != nil {
			host = strings.TrimPrefix(strings.TrimSuffix(trimmed, "]"), "[")
		}
		return net.JoinHostPort(host, strconv.Itoa(portFlag)), nil
	default:
		p := cfgServePort
		if p <= 0 {
			p = config.DefaultServePort
		}
		if p > 65535 {
			return "", model.NewValidationError("configured serve_port %d out of range (1..65535)", p)
		}
		return fmt.Sprintf("127.0.0.1:%d", p), nil
	}
}

func cmdServe(gf *globalFlags) *cobra.Command {
	var addr string
	var port int
	var uiEnabled bool
	var reapInterval time.Duration
	defaults := model.DefaultTierShadowRates()
	var shadowFast, shadowStandard, shadowFrontier float64
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Start the local dag HTTP/WebSocket daemon and embedded live UI",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			rc, err := openRuntime(ctx, gf, true)
			if err != nil {
				return err
			}
			defer rc.Close()

			cfg, err := config.Load(rc.dataDir)
			if err != nil {
				return err
			}
			listenAddr, err := resolveServeAddr(
				addr, cmd.Flags().Changed("addr"),
				port, cmd.Flags().Changed("port"),
				cfg.ServePort,
			)
			if err != nil {
				return err
			}

			rates := cfg.ToShadowRates()
			if cmd.Flags().Changed("shadow-fast") {
				rates.FastUSDPerRun = shadowFast
			}
			if cmd.Flags().Changed("shadow-standard") {
				rates.StandardUSDPerRun = shadowStandard
			}
			if cmd.Flags().Changed("shadow-frontier") {
				rates.FrontierUSDPerRun = shadowFrontier
			}
			rc.router.ShadowRates = rates
			rc.router.StartReaper(ctx, reapInterval)

			// Write .dag/daemon.json for zero-config CLI/MCP discovery
			infoPath := filepath.Join(rc.dataDir, "daemon.json")
			infoBytes, _ := json.MarshalIndent(client.DaemonInfo{
				Addr:  listenAddr,
				PID:   os.Getpid(),
				Token: gf.Token,
			}, "", "  ")
			_ = os.WriteFile(infoPath, infoBytes, 0o600)
			defer os.Remove(infoPath)

			srv := server.New(rc.engine, rc.router, gf.Token, uiEnabled)
			fmt.Fprintf(os.Stderr, "dag daemon listening on http://%s (data: %s, ui: %v)\n", listenAddr, rc.dataDir, uiEnabled)
			return srv.ListenAndServe(ctx, listenAddr)
		},
	}
	cmd.Flags().StringVar(&addr, "addr", fmt.Sprintf("127.0.0.1:%d", config.DefaultServePort), "Listen address")
	cmd.Flags().IntVarP(&port, "port", "p", config.DefaultServePort, "Listen TCP port (1..65535; overrides configured serve_port)")
	cmd.Flags().BoolVar(&uiEnabled, "ui", true, "Serve embedded live Angular UI")
	cmd.Flags().DurationVar(&reapInterval, "reap-interval", 5*time.Second, "Lease expiration reaper interval")
	cmd.Flags().Float64Var(&shadowFast, "shadow-fast", defaults.FastUSDPerRun, "Estimated shadow USD per fast-tier subscription run")
	cmd.Flags().Float64Var(&shadowStandard, "shadow-standard", defaults.StandardUSDPerRun, "Estimated shadow USD per standard-tier subscription run")
	cmd.Flags().Float64Var(&shadowFrontier, "shadow-frontier", defaults.FrontierUSDPerRun, "Estimated shadow USD per frontier-tier subscription run")
	return cmd
}

func cmdMCP(gf *globalFlags) *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Run stdio MCP bridge forwarding tool calls to the local dag daemon",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			rc, err := openRuntime(ctx, gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			srv := mcp.NewServer(&mcp.Backend{
				Client:  rc.client,
				Engine:  rc.engine,
				Router:  rc.router,
				DataDir: rc.dataDir,
			})
			return srv.ServeStdio(ctx, os.Stdin, os.Stdout)
		},
	}
}

// --- Orchestrator Commands ---

func cmdPlan(gf *globalFlags) *cobra.Command {
	planCmd := &cobra.Command{Use: "plan", Short: "Manage declarative graph plans"}

	var graphID, repo string
	applyCmd := &cobra.Command{
		Use:   "apply <plan.yaml>",
		Short: "Apply a declarative YAML/JSON graph plan",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(args[0])
			if err != nil {
				return err
			}
			var plan model.PlanSpec
			if err := yaml.Unmarshal(raw, &plan); err != nil {
				return model.NewValidationError("parse plan %s: %v", args[0], err)
			}
			if graphID == "" {
				graphID = strings.TrimSuffix(filepath.Base(args[0]), filepath.Ext(args[0]))
			}
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			repoRoot := repo
			if repoRoot == "" {
				repoRoot = rc.repoDir
			}
			absRepo, _ := filepath.Abs(repoRoot)

			var res *model.MutateResult
			if rc.client != nil {
				res, err = rc.client.ApplyPlan(cmd.Context(), graphID, absRepo, "orchestrator", plan)
			} else {
				res, err = rc.engine.ApplyPlan(cmd.Context(), graphID, absRepo, "orchestrator", plan)
			}
			if err != nil {
				return err
			}
			printOutput(gf, res, func() {
				fmt.Printf("Applied plan to graph %q (version %d)\n", res.GraphID, res.NewVersion)
				for _, w := range res.Warnings {
					fmt.Printf("  warning: %s\n", w)
				}
			})
			return nil
		},
	}
	applyCmd.Flags().StringVar(&graphID, "graph", "g1", "Target graph ID")
	applyCmd.Flags().StringVar(&repo, "repo", "", "Git repository root (optional)")
	planCmd.AddCommand(applyCmd)
	return planCmd
}

func cmdStatus(gf *globalFlags) *cobra.Command {
	var graphID string
	var version int64
	cmd := &cobra.Command{
		Use:   "status",
		Short: "Show graph status, nodes, active leases, and workers",
		RunE: func(cmd *cobra.Command, args []string) error {
			if version < 0 {
				return model.NewValidationError("--version must be a positive integer")
			}
			if version > 0 && graphID == "" {
				return model.NewValidationError("--graph is required when --version is specified")
			}
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			if graphID == "" {
				var graphs []model.Graph
				if rc.client != nil {
					graphs, err = rc.client.ListGraphs(cmd.Context())
				} else {
					err = rc.store.WithRead(cmd.Context(), func(tx store.ReadTx) error {
						var e error
						graphs, e = tx.ListGraphs(cmd.Context())
						return e
					})
				}
				if err != nil {
					return err
				}
				printOutput(gf, map[string]any{"graphs": graphs}, func() {
					tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
					fmt.Fprintln(tw, "GRAPH\tTITLE\tVERSION\tPAUSED\tSPENT_USD")
					for _, g := range graphs {
						fmt.Fprintf(tw, "%s\t%s\t%d\t%v\t$%.4f\n", g.GraphID, g.Title, g.Version, g.Paused, g.SpentUSD)
					}
					_ = tw.Flush()
				})
				return nil
			}

			var snap *model.GraphSnapshot
			if version > 0 {
				if rc.client != nil {
					snap, err = rc.client.GetGraphVersion(cmd.Context(), graphID, version)
				} else {
					snap, err = rc.engine.GetVersionSnapshot(cmd.Context(), graphID, version)
				}
			} else {
				if rc.client != nil {
					snap, err = rc.client.GetGraph(cmd.Context(), graphID)
				} else {
					snap, err = rc.engine.GetSnapshot(cmd.Context(), graphID)
				}
			}
			if err != nil {
				return err
			}
			printOutput(gf, snap, func() {
				fmt.Printf("Graph: %s (%s) | v%d | paused=%v | spent=$%.4f\n",
					snap.Graph.GraphID, snap.Graph.Title, snap.Graph.Version, snap.Graph.Paused, snap.Graph.SpentUSD)
				if u := snap.Utilization; u != nil {
					fmt.Printf("Utilization: mode=%s | runs=%d | compute=%ds | actual=$%.4f | shadow=~$%.4f | zero_token_merges=%d | early_cutoff=%d\n",
						u.BillingMode, u.TotalAttempts, u.TotalComputeSec, u.ActualSpentUSD, u.ShadowSpentUSD, u.ZeroTokenMerges, u.EarlyCutoffHits)
				}
				if len(snap.CriticalPath) > 0 {
					fmt.Printf("Critical path: %s\n", strings.Join(snap.CriticalPath, " -> "))
				}
				tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
				fmt.Fprintln(tw, "NODE\tKIND\tSTATE\tTIER\tATTEMPT\tCP_WEIGHT\tPAUSED")
				for _, n := range snap.Nodes {
					fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%.1f\t%v\n",
						n.NodeID, n.Kind, n.State, n.EffectiveMinTier, n.Attempt, n.CriticalPathWeight, n.Paused)
				}
				_ = tw.Flush()
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "", "Graph ID (omit to list all graphs)")
	cmd.Flags().Int64Var(&version, "version", 0, "Optional graph version to inspect (0 = live current)")
	return cmd
}

func cmdInspect(gf *globalFlags) *cobra.Command {
	var graphID, roleFilter string
	var showOutput bool
	var attemptFilter int
	var version int64
	cmd := &cobra.Command{
		Use:   "inspect <node-id>",
		Short: "Inspect a node's contract, artifacts, agent outputs, leases, and last error",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if version < 0 {
				return model.NewValidationError("--version must be a positive integer")
			}
			nodeID := args[0]
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			if showOutput {
				var outputs []model.NodeOutput
				if version > 0 {
					var snap *model.GraphSnapshot
					if rc.client != nil {
						snap, err = rc.client.GetGraphVersion(cmd.Context(), graphID, version)
					} else {
						snap, err = rc.engine.GetVersionSnapshot(cmd.Context(), graphID, version)
					}
					if err != nil {
						return err
					}
					for _, o := range snap.Outputs {
						if o.NodeID == nodeID {
							outputs = append(outputs, o)
						}
					}
				} else if rc.client != nil {
					outputs, err = rc.client.ListNodeOutputs(cmd.Context(), graphID, nodeID)
				} else {
					outputs, err = rc.engine.ListNodeOutputs(cmd.Context(), graphID, nodeID)
				}
				if err != nil {
					return err
				}
				var selected *model.NodeOutput
				for i := range outputs {
					o := outputs[i]
					if attemptFilter > 0 && o.Attempt != attemptFilter {
						continue
					}
					if roleFilter != "" && string(o.Role) != roleFilter {
						continue
					}
					selected = &o
					break
				}
				if selected == nil {
					return &model.NotFoundError{Message: fmt.Sprintf("no attached agent output found for node %q in graph %q", nodeID, graphID)}
				}
				var raw []byte
				if rc.client != nil {
					raw, err = rc.client.GetArtifact(cmd.Context(), selected.ArtifactID)
				} else {
					raw, err = rc.engine.BlobStore.GetBytes(selected.ArtifactID)
				}
				if err != nil {
					return err
				}
				if gf.JSON {
					printOutput(gf, map[string]any{
						"output":  selected,
						"content": string(raw),
					}, nil)
					return nil
				}
				_, _ = os.Stdout.Write(raw)
				if len(raw) > 0 && raw[len(raw)-1] != '\n' {
					fmt.Println()
				}
				return nil
			}

			var snap *model.GraphSnapshot
			if version > 0 {
				if rc.client != nil {
					snap, err = rc.client.GetGraphVersion(cmd.Context(), graphID, version)
				} else {
					snap, err = rc.engine.GetVersionSnapshot(cmd.Context(), graphID, version)
				}
			} else if rc.client != nil {
				snap, err = rc.client.GetGraph(cmd.Context(), graphID)
			} else {
				snap, err = rc.engine.GetSnapshot(cmd.Context(), graphID)
			}
			if err != nil {
				return err
			}
			for _, n := range snap.Nodes {
				if n.NodeID == nodeID {
					var arts []model.Artifact
					for _, a := range snap.Artifacts {
						if a.NodeID == nodeID {
							arts = append(arts, a)
						}
					}
					var outs []model.NodeOutput
					for _, o := range snap.Outputs {
						if o.NodeID == nodeID {
							outs = append(outs, o)
						}
					}
					out := map[string]any{
						"graph_version": snap.Graph.Version,
						"node":          n,
						"artifacts":     arts,
						"outputs":       outs,
					}
					printOutput(gf, out, nil)
					return nil
				}
			}
			return &model.NotFoundError{Message: fmt.Sprintf("node %q not found in graph %q", nodeID, graphID)}
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&version, "version", 0, "Optional graph version to inspect (0 = live current)")
	cmd.Flags().BoolVar(&showOutput, "output", false, "Print the latest attached full agent output / transcript for this node")
	cmd.Flags().IntVar(&attemptFilter, "attempt", 0, "Optional attempt number filter when using --output (default: latest)")
	cmd.Flags().StringVar(&roleFilter, "role", "", "Optional role filter (executor|verifier) when using --output")
	return cmd
}

func cmdVersions(gf *globalFlags) *cobra.Command {
	var graphID string
	versionsCmd := &cobra.Command{
		Use:   "versions",
		Short: "List persisted OCC graph versions or restore a historical version",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var versions []model.GraphVersionSummary
			if rc.client != nil {
				versions, err = rc.client.ListGraphVersions(cmd.Context(), graphID)
			} else {
				versions, err = rc.engine.ListGraphVersions(cmd.Context(), graphID)
			}
			if err != nil {
				return err
			}
			var currentVersion int64
			for _, v := range versions {
				if v.IsCurrent {
					currentVersion = v.Version
					break
				}
			}
			printOutput(gf, map[string]any{
				"graph_id":        graphID,
				"current_version": currentVersion,
				"versions":        versions,
			}, func() {
				tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
				fmt.Fprintln(tw, "VERSION\tCURRENT\tTITLE\tNODES\tEDGES\tACTOR\tSUMMARY\tCREATED_AT")
				for _, v := range versions {
					cur := ""
					if v.IsCurrent {
						cur = "*"
					}
					ts := ""
					if v.CreatedAt > 0 {
						ts = time.Unix(v.CreatedAt, 0).UTC().Format(time.RFC3339)
					}
					fmt.Fprintf(tw, "v%d\t%s\t%s\t%d\t%d\t%s\t%s\t%s\n",
						v.Version, cur, v.Title, v.NodeCount, v.EdgeCount, v.ActorID, v.Summary, ts)
				}
				_ = tw.Flush()
			})
			return nil
		},
	}
	versionsCmd.PersistentFlags().StringVar(&graphID, "graph", "g1", "Graph ID")

	var expectedVersion int64
	var onActive string
	restoreCmd := &cobra.Command{
		Use:   "restore <version>",
		Short: "Atomically restore a historical graph version as a new vN+1 version",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			targetVer, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil || targetVer <= 0 {
				return model.NewValidationError("invalid target version %q: must be a positive integer", args[0])
			}
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var res *model.MutateResult
			if rc.client != nil {
				res, err = rc.client.RestoreGraphVersion(cmd.Context(), graphID, targetVer, "cli", expectedVersion, model.OnActivePolicy(onActive))
			} else {
				res, err = rc.engine.RestoreGraphVersion(cmd.Context(), graphID, targetVer, "cli", expectedVersion, model.OnActivePolicy(onActive))
			}
			if err != nil {
				return err
			}
			printOutput(gf, res, func() {
				fmt.Printf("Restored graph %q from v%d -> version %d (events=%d, preempted=%d)\n",
					res.GraphID, targetVer, res.NewVersion, res.EventsEmitted, len(res.PreemptedNodes))
			})
			return nil
		},
	}
	restoreCmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected current graph version for OCC")
	restoreCmd.Flags().StringVar(&onActive, "on-active", "PREEMPT", "Policy for active nodes: PREEMPT|DRAIN_THEN_RECONCILE|REJECT")
	versionsCmd.AddCommand(restoreCmd)

	return versionsCmd
}

func cmdMutate(gf *globalFlags) *cobra.Command {
	var graphID, filePath, onActive string
	var expectedVersion int64
	var strictScopes bool
	cmd := &cobra.Command{
		Use:   "mutate",
		Short: "Atomically mutate a live graph with optimistic concurrency control",
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(filePath)
			if err != nil {
				return err
			}
			var req model.MutateRequest
			// Accept either full MutateRequest or bare array of MutationOp
			if err := yaml.Unmarshal(raw, &req); err != nil || len(req.Operations) == 0 {
				var ops []model.MutationOp
				if err2 := yaml.Unmarshal(raw, &ops); err2 != nil {
					return model.NewValidationError("parse operations file %s: %v", filePath, err2)
				}
				req.Operations = ops
			}
			if expectedVersion > 0 {
				req.ExpectedVersion = expectedVersion
			}
			if onActive != "" {
				req.OnActive = model.OnActivePolicy(onActive)
			}
			if strictScopes {
				req.StrictScopes = true
			}
			return executeMutate(cmd.Context(), gf, graphID, req)
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version for OCC")
	cmd.Flags().StringVar(&filePath, "file", "", "JSON/YAML file of mutation operations")
	cmd.Flags().StringVar(&onActive, "on-active", "PREEMPT", "Policy for active nodes: PREEMPT|DRAIN_THEN_RECONCILE|REJECT")
	cmd.Flags().BoolVar(&strictScopes, "strict-scopes", false, "Reject overlapping concurrent write_scopes as errors")
	_ = cmd.MarkFlagRequired("file")
	return cmd
}

func cmdSplit(gf *globalFlags) *cobra.Command {
	var graphID, filePath, onActive string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "split <node-id>",
		Short: "Atomically split one node into a subgraph and rewire edges",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			raw, err := os.ReadFile(filePath)
			if err != nil {
				return err
			}
			var spec struct {
				SubNodes      []model.Contract  `json:"sub_nodes" yaml:"sub_nodes"`
				InternalEdges []model.EdgeSpec  `json:"internal_edges" yaml:"internal_edges"`
				InMap         map[string]string `json:"in_map" yaml:"in_map"`
				OutMap        map[string]string `json:"out_map" yaml:"out_map"`
			}
			if err := yaml.Unmarshal(raw, &spec); err != nil {
				return model.NewValidationError("parse subdag %s: %v", filePath, err)
			}
			return executeMutate(cmd.Context(), gf, graphID, model.MutateRequest{
				ExpectedVersion: expectedVersion,
				OnActive:        model.OnActivePolicy(onActive),
				Operations: []model.MutationOp{{
					Op:            model.OpSplitNode,
					NodeID:        args[0],
					SubNodes:      spec.SubNodes,
					InternalEdges: spec.InternalEdges,
					InMap:         spec.InMap,
					OutMap:        spec.OutMap,
				}},
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().StringVar(&filePath, "file", "", "Sub-DAG YAML/JSON file")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version")
	cmd.Flags().StringVar(&onActive, "on-active", "PREEMPT", "Active node handling policy")
	_ = cmd.MarkFlagRequired("file")
	return cmd
}

func cmdInvalidate(gf *globalFlags) *cobra.Command {
	var graphID, onActive, reason string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "invalidate <node-id>",
		Short: "Force-invalidate a node and propagate STALE downstream",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeMutate(cmd.Context(), gf, graphID, model.MutateRequest{
				ExpectedVersion: expectedVersion,
				OnActive:        model.OnActivePolicy(onActive),
				Operations: []model.MutationOp{{
					Op:     model.OpForceInvalidate,
					NodeID: args[0],
					Reason: reason,
				}},
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version")
	cmd.Flags().StringVar(&onActive, "on-active", "PREEMPT", "Active node handling policy")
	cmd.Flags().StringVar(&reason, "reason", "", "Invalidation reason")
	return cmd
}

func cmdPause(gf *globalFlags) *cobra.Command {
	var graphID string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "pause <node-id|all>",
		Short: "Pause a subgraph or the entire graph",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := args[0]
			return executeMutateAutoVer(cmd.Context(), gf, graphID, expectedVersion, model.MutationOp{
				Op:     model.OpPauseSubgraph,
				NodeID: target,
				All:    target == "all",
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version (0 = auto-fetch)")
	return cmd
}

func cmdResume(gf *globalFlags) *cobra.Command {
	var graphID string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "resume <node-id|all>",
		Short: "Resume a paused subgraph or graph",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := args[0]
			return executeMutateAutoVer(cmd.Context(), gf, graphID, expectedVersion, model.MutationOp{
				Op:     model.OpResumeSubgraph,
				NodeID: target,
				All:    target == "all",
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version (0 = auto-fetch)")
	return cmd
}

func cmdApprove(gf *globalFlags) *cobra.Command {
	var graphID string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "approve <node-id>",
		Short: "Approve a node waiting at a human gate",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeMutateAutoVer(cmd.Context(), gf, graphID, expectedVersion, model.MutationOp{
				Op:     model.OpApproveGate,
				NodeID: args[0],
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version (0 = auto-fetch)")
	return cmd
}

func cmdReject(gf *globalFlags) *cobra.Command {
	var graphID, reason string
	var expectedVersion int64
	cmd := &cobra.Command{
		Use:   "reject <node-id>",
		Short: "Reject a node at a human gate and return it to READY with feedback",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return executeMutateAutoVer(cmd.Context(), gf, graphID, expectedVersion, model.MutationOp{
				Op:     model.OpRejectGate,
				NodeID: args[0],
				Reason: reason,
			})
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	cmd.Flags().StringVar(&reason, "reason", "", "Rejection feedback")
	cmd.Flags().Int64Var(&expectedVersion, "expected-version", 0, "Expected graph version (0 = auto-fetch)")
	return cmd
}

func cmdGit(gf *globalFlags) *cobra.Command {
	gitCmd := &cobra.Command{Use: "git", Short: "Git output branch operations"}
	var graphID, branch string
	applyCmd := &cobra.Command{
		Use:   "apply",
		Short: "Apply the verified refs/heads/dag-out/<graph> branch onto your repository HEAD",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			if branch == "" {
				branch = "dag-out/" + graphID
			}
			if rc.client != nil {
				out, err := rc.client.GitApply(cmd.Context(), graphID, branch)
				if err != nil {
					return err
				}
				printOutput(gf, out, func() { fmt.Printf("Applied %s: %v\n", branch, out["output"]) })
				return nil
			}
			snap, err := rc.engine.GetSnapshot(cmd.Context(), graphID)
			if err != nil {
				return err
			}
			out, err := rc.engine.GitWS.ApplyOutputRef(cmd.Context(), snap.Graph.RepoRoot, branch)
			if err != nil {
				return err
			}
			printOutput(gf, map[string]any{"branch": branch, "output": out}, func() {
				fmt.Printf("Applied %s\n%s\n", branch, out)
			})
			return nil
		},
	}
	applyCmd.Flags().StringVar(&graphID, "graph", "g1", "Graph ID")
	applyCmd.Flags().StringVar(&branch, "branch", "", "Output branch to apply (default dag-out/<graph>)")
	gitCmd.AddCommand(applyCmd)
	return gitCmd
}

func executeMutate(ctx context.Context, gf *globalFlags, graphID string, req model.MutateRequest) error {
	rc, err := openRuntime(ctx, gf, false)
	if err != nil {
		return err
	}
	defer rc.Close()

	var res *model.MutateResult
	if rc.client != nil {
		res, err = rc.client.Mutate(ctx, graphID, "cli", req)
	} else {
		res, err = rc.engine.Mutate(ctx, graphID, "cli", req)
	}
	if err != nil {
		return err
	}
	printOutput(gf, res, func() {
		fmt.Printf("Mutated graph %q -> version %d (events=%d, staled=%d, preempted=%d)\n",
			res.GraphID, res.NewVersion, res.EventsEmitted, len(res.StaledNodes), len(res.PreemptedNodes))
	})
	return nil
}

func executeMutateAutoVer(ctx context.Context, gf *globalFlags, graphID string, expectedVersion int64, op model.MutationOp) error {
	rc, err := openRuntime(ctx, gf, false)
	if err != nil {
		return err
	}
	defer rc.Close()

	if expectedVersion <= 0 {
		var snap *model.GraphSnapshot
		if rc.client != nil {
			snap, err = rc.client.GetGraph(ctx, graphID)
		} else {
			snap, err = rc.engine.GetSnapshot(ctx, graphID)
		}
		if err != nil {
			return err
		}
		expectedVersion = snap.Graph.Version
	}
	req := model.MutateRequest{
		ExpectedVersion: expectedVersion,
		OnActive:        model.OnActivePreempt,
		Operations:      []model.MutationOp{op},
	}
	var res *model.MutateResult
	if rc.client != nil {
		res, err = rc.client.Mutate(ctx, graphID, "cli", req)
	} else {
		res, err = rc.engine.Mutate(ctx, graphID, "cli", req)
	}
	if err != nil {
		return err
	}
	printOutput(gf, res, func() {
		fmt.Printf("Mutated graph %q -> version %d\n", res.GraphID, res.NewVersion)
	})
	return nil
}

// --- Worker & Verifier Commands ---

func cmdClaim(gf *globalFlags) *cobra.Command {
	var graphID, role, caps, tier, modelName, workerID, runtimeName, nodeID string
	var waitDur time.Duration
	var ttlSec int

	cmd := &cobra.Command{
		Use:   "claim",
		Short: "Atomically claim the highest-scoring eligible node lease",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var capList []string
			for _, c := range strings.Split(caps, ",") {
				c = strings.TrimSpace(c)
				if c != "" {
					capList = append(capList, c)
				}
			}
			req := router.ClaimRequest{
				GraphID:      graphID,
				Role:         model.LeaseRole(role),
				WorkerID:     workerID,
				Runtime:      runtimeName,
				Model:        modelName,
				Tier:         model.ParseTier(tier),
				Capabilities: capList,
				TTLSec:       ttlSec,
				NodeID:       nodeID,
			}

			var resp *router.ClaimResponse
			if rc.client != nil {
				resp, err = rc.client.Claim(cmd.Context(), req, waitDur)
			} else {
				deadline := time.Now().Add(waitDur)
				for {
					resp, err = rc.router.Claim(cmd.Context(), req)
					var nw *model.NoWorkError
					if err == nil || !errors.As(err, &nw) || waitDur <= 0 || time.Now().After(deadline) {
						break
					}
					select {
					case <-cmd.Context().Done():
						return cmd.Context().Err()
					case <-time.After(500 * time.Millisecond):
					}
				}
			}
			if err != nil {
				return err
			}
			printOutput(gf, resp, func() {
				fmt.Printf("Claimed %s/%s (attempt %d)\n  lease: %s\n  token: %d\n",
					resp.GraphID, resp.NodeID, resp.Attempt, resp.Lease.LeaseID, resp.Lease.FencingToken)
				if resp.WorkspaceDir != "" {
					fmt.Printf("  workspace: %s\n", resp.WorkspaceDir)
				}
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&graphID, "graph", "", "Optional graph ID filter")
	cmd.Flags().StringVar(&role, "role", "executor", "Lease role: executor|verifier")
	cmd.Flags().StringVar(&caps, "caps", "", "Comma-separated worker capabilities")
	cmd.Flags().StringVar(&tier, "tier", "standard", "Worker tier: fast|standard|frontier")
	cmd.Flags().StringVar(&modelName, "model", "", "Model identifier (e.g. claude-sonnet, gemini-2.5-pro)")
	cmd.Flags().StringVar(&workerID, "worker-id", "", "Stable worker ID")
	cmd.Flags().StringVar(&runtimeName, "runtime", "cli", "Worker runtime label")
	cmd.Flags().StringVar(&nodeID, "node", "", "Optional explicit node ID")
	cmd.Flags().DurationVar(&waitDur, "wait", 0, "Long-poll duration waiting for matching work (e.g. 30s)")
	cmd.Flags().IntVar(&ttlSec, "ttl", 60, "Lease TTL in seconds")
	return cmd
}

func cmdHeartbeat(gf *globalFlags) *cobra.Command {
	var leaseID string
	var token int64
	var extendSec int
	cmd := &cobra.Command{
		Use:   "heartbeat",
		Short: "Extend an active lease TTL with its fencing token",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var l *model.Lease
			if rc.client != nil {
				l, err = rc.client.Heartbeat(cmd.Context(), leaseID, token, extendSec)
			} else {
				l, err = rc.router.Heartbeat(cmd.Context(), leaseID, token, extendSec)
			}
			if err != nil {
				return err
			}
			printOutput(gf, l, func() {
				fmt.Printf("Heartbeat OK for %s (expires_at=%d)\n", l.LeaseID, l.ExpiresAt)
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&leaseID, "lease", "", "Lease ID")
	cmd.Flags().Int64Var(&token, "token", 0, "Fencing token")
	cmd.Flags().IntVar(&extendSec, "ttl", 60, "TTL extension in seconds")
	_ = cmd.MarkFlagRequired("lease")
	_ = cmd.MarkFlagRequired("token")
	return cmd
}

func cmdArtifact(gf *globalFlags) *cobra.Command {
	artCmd := &cobra.Command{Use: "artifact", Short: "Content-addressed artifact operations"}
	var outPath string
	getCmd := &cobra.Command{
		Use:   "get <artifact-id>",
		Short: "Fetch an artifact by its SHA-256 content hash",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			hash := args[0]
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var raw []byte
			if rc.client != nil {
				raw, err = rc.client.GetArtifact(cmd.Context(), hash)
			} else {
				raw, err = rc.engine.BlobStore.GetBytes(hash)
			}
			if err != nil {
				return err
			}
			if outPath != "" {
				if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(outPath, raw, 0o644); err != nil {
					return err
				}
				printOutput(gf, map[string]any{"artifact_id": hash, "out": outPath, "bytes": len(raw)}, func() {
					fmt.Printf("Wrote %d bytes to %s\n", len(raw), outPath)
				})
				return nil
			}
			_, _ = os.Stdout.Write(raw)
			return nil
		},
	}
	getCmd.Flags().StringVar(&outPath, "out", "", "Write artifact bytes to file path")
	artCmd.AddCommand(getCmd)
	return artCmd
}

func cmdSubmit(gf *globalFlags) *cobra.Command {
	var leaseID, commitMsg, agentOutputPath, outputLogPath, agentOutputSummary string
	var token, inTok, outTok int64
	var costUSD float64
	var commitWorktree bool
	var artPairs []string

	cmd := &cobra.Command{
		Use:   "submit",
		Short: "Submit artifacts and/or commit worktree for an active executor lease",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			var specs []router.SubmitArtifactSpec
			for _, pair := range artPairs {
				idx := strings.IndexByte(pair, '=')
				if idx <= 0 {
					return model.NewValidationError("invalid --artifact %q (expected name=path)", pair)
				}
				name := pair[:idx]
				path := pair[idx+1:]
				raw, err := os.ReadFile(path)
				if err != nil {
					return model.NewValidationError("read artifact %s (%s): %v", name, path, err)
				}
				specs = append(specs, router.SubmitArtifactSpec{
					Name:    name,
					Content: raw,
				})
			}

			agentOutputText, err := readAgentOutputFiles(agentOutputPath, outputLogPath)
			if err != nil {
				return err
			}

			req := router.SubmitRequest{
				LeaseID:            leaseID,
				FencingToken:       token,
				CommitWorktree:     commitWorktree,
				CommitMessage:      commitMsg,
				Artifacts:          specs,
				InputTokens:        inTok,
				OutputTokens:       outTok,
				CostUSD:            costUSD,
				AgentOutput:        agentOutputText,
				AgentOutputSummary: agentOutputSummary,
			}

			var resp *router.SubmitResponse
			if rc.client != nil {
				resp, err = rc.client.Submit(cmd.Context(), req)
			} else {
				resp, err = rc.router.Submit(cmd.Context(), req)
			}
			if err != nil {
				return err
			}
			printOutput(gf, resp, func() {
				fmt.Printf("Submitted %s/%s -> state=%s passed=%v\n", resp.GraphID, resp.NodeID, resp.State, resp.Passed)
				for _, gr := range resp.GateResults {
					status := "PASS"
					if !gr.Passed {
						status = "FAIL"
					}
					fmt.Printf("  [%s] %s (%s) %s\n", status, gr.GateID, gr.Type, gr.Error)
				}
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&leaseID, "lease", "", "Lease ID")
	cmd.Flags().Int64Var(&token, "token", 0, "Fencing token")
	cmd.Flags().StringArrayVar(&artPairs, "artifact", nil, "Artifact output in name=path format (repeatable)")
	cmd.Flags().BoolVar(&commitWorktree, "commit-worktree", false, "Stage, commit, and pin the attempt's git worktree")
	cmd.Flags().StringVar(&commitMsg, "message", "", "Optional git commit message")
	cmd.Flags().Int64Var(&inTok, "input-tokens", 0, "Optional self-reported input tokens")
	cmd.Flags().Int64Var(&outTok, "output-tokens", 0, "Optional self-reported output tokens")
	cmd.Flags().Float64Var(&costUSD, "cost-usd", 0, "Optional self-reported cost in USD")
	cmd.Flags().StringVar(&agentOutputPath, "agent-output", "", "Path to full agent output / transcript file to attach to this node attempt")
	cmd.Flags().StringVar(&outputLogPath, "output-log", "", "Path to agent stdout/stderr log file to attach to this node attempt")
	cmd.Flags().StringVar(&agentOutputSummary, "agent-output-summary", "", "Optional short summary for the attached agent output")
	_ = cmd.MarkFlagRequired("lease")
	_ = cmd.MarkFlagRequired("token")
	return cmd
}

func cmdVerifyReport(gf *globalFlags) *cobra.Command {
	var leaseID, reportPath, summary, agentOutputPath, outputLogPath, agentOutputSummary string
	var token int64
	var passFlag, failFlag bool
	var costUSD float64

	cmd := &cobra.Command{
		Use:   "verify-report",
		Short: "Submit a semantic verification pass/fail report for a verifier lease",
		RunE: func(cmd *cobra.Command, args []string) error {
			if passFlag == failFlag {
				return model.NewValidationError("specify exactly one of --pass or --fail")
			}
			var report model.VerifyReport
			if reportPath != "" {
				raw, err := os.ReadFile(reportPath)
				if err != nil {
					return err
				}
				if err := json.Unmarshal(raw, &report); err != nil {
					return model.NewValidationError("parse report json: %v", err)
				}
			}
			report.Passed = passFlag
			if summary != "" {
				report.Summary = summary
			}
			agentOutputText, err := readAgentOutputFiles(agentOutputPath, outputLogPath)
			if err != nil {
				return err
			}

			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			req := router.VerifyReportRequest{
				LeaseID:            leaseID,
				FencingToken:       token,
				Report:             report,
				CostUSD:            costUSD,
				AgentOutput:        agentOutputText,
				AgentOutputSummary: agentOutputSummary,
			}
			var resp *router.SubmitResponse
			if rc.client != nil {
				resp, err = rc.client.VerifyReport(cmd.Context(), "_", req)
			} else {
				resp, err = rc.router.SubmitVerifyReport(cmd.Context(), req)
			}
			if err != nil {
				return err
			}
			printOutput(gf, resp, func() {
				fmt.Printf("Verification recorded for %s/%s -> state=%s passed=%v\n", resp.GraphID, resp.NodeID, resp.State, resp.Passed)
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&leaseID, "lease", "", "Verifier lease ID")
	cmd.Flags().Int64Var(&token, "token", 0, "Fencing token")
	cmd.Flags().BoolVar(&passFlag, "pass", false, "Mark semantic verification passed")
	cmd.Flags().BoolVar(&failFlag, "fail", false, "Mark semantic verification failed")
	cmd.Flags().StringVar(&reportPath, "report", "", "Optional structured JSON rubric report file")
	cmd.Flags().StringVar(&summary, "summary", "", "Optional summary text")
	cmd.Flags().Float64Var(&costUSD, "cost-usd", 0, "Optional self-reported verifier cost USD")
	cmd.Flags().StringVar(&agentOutputPath, "agent-output", "", "Path to full verifier agent output / transcript file to attach")
	cmd.Flags().StringVar(&outputLogPath, "output-log", "", "Path to verifier stdout/stderr log file to attach")
	cmd.Flags().StringVar(&agentOutputSummary, "agent-output-summary", "", "Optional short summary for the attached verifier output")
	_ = cmd.MarkFlagRequired("lease")
	_ = cmd.MarkFlagRequired("token")
	return cmd
}

func readAgentOutputFiles(agentOutputPath, outputLogPath string) (string, error) {
	var parts []string
	if agentOutputPath != "" {
		raw, err := os.ReadFile(agentOutputPath)
		if err != nil {
			return "", model.NewValidationError("read --agent-output %s: %v", agentOutputPath, err)
		}
		parts = append(parts, string(raw))
	}
	if outputLogPath != "" && outputLogPath != agentOutputPath {
		raw, err := os.ReadFile(outputLogPath)
		if err != nil {
			return "", model.NewValidationError("read --output-log %s: %v", outputLogPath, err)
		}
		parts = append(parts, string(raw))
	}
	return strings.Join(parts, "\n\n"), nil
}

func cmdFail(gf *globalFlags) *cobra.Command {
	var leaseID, reason, detail, class string
	var token int64
	cmd := &cobra.Command{
		Use:   "fail",
		Short: "Report an explicit worker failure (e.g. blocked_by_spec)",
		RunE: func(cmd *cobra.Command, args []string) error {
			rc, err := openRuntime(cmd.Context(), gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			req := router.FailRequest{
				LeaseID:      leaseID,
				FencingToken: token,
				Class:        model.FailureClass(class),
				Reason:       reason,
				Detail:       detail,
			}
			var node *model.Node
			if rc.client != nil {
				node, err = rc.client.FailLease(cmd.Context(), req)
			} else {
				node, err = rc.router.FailLease(cmd.Context(), req)
			}
			if err != nil {
				return err
			}
			printOutput(gf, node, func() {
				fmt.Printf("Node %s transitioned to %s (reason=%s)\n", node.NodeID, node.State, reason)
			})
			return nil
		},
	}
	cmd.Flags().StringVar(&leaseID, "lease", "", "Lease ID")
	cmd.Flags().Int64Var(&token, "token", 0, "Fencing token")
	cmd.Flags().StringVar(&reason, "reason", "blocked_by_spec", "Failure reason (blocked_by_spec, infra_or_timeout, gate_failed)")
	cmd.Flags().StringVar(&class, "class", "", "Optional explicit failure class")
	cmd.Flags().StringVar(&detail, "detail", "", "Detailed explanation for orchestrator/retry")
	_ = cmd.MarkFlagRequired("lease")
	_ = cmd.MarkFlagRequired("token")
	return cmd
}
