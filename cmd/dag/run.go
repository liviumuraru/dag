package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/liviumuraru/dag/internal/client"
	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/liviumuraru/dag/internal/runner"
	"github.com/liviumuraru/dag/internal/server"
	"github.com/spf13/cobra"
)

func cmdRun(gf *globalFlags) *cobra.Command {
	var (
		graphID         string
		repo            string
		concurrency     int
		runtimeName     string
		modelName       string
		fastModel       string
		standardModel   string
		frontierModel   string
		verifierRuntime string
		verifierModel   string
		cmdTemplate     string
		sandbox         bool
		extraArgs       []string
		noVerify        bool
		serve           bool
		port            int
		apply           bool
		timeout         time.Duration
	)

	cmd := &cobra.Command{
		Use:   "run [plan.yaml]",
		Short: "Apply (optional) and execute a DAG graph to completion with a headless worker pool",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			var planPath string
			if len(args) == 1 {
				planPath = args[0]
			}
			if strings.TrimSpace(graphID) == "" && planPath != "" {
				graphID = strings.TrimSuffix(filepath.Base(planPath), filepath.Ext(planPath))
			}
			if strings.TrimSpace(graphID) == "" {
				return model.NewValidationError("either [plan.yaml] or --graph <id> is required")
			}
			if concurrency <= 0 {
				return model.NewValidationError("--concurrency must be >= 1")
			}

			rc, err := openRuntime(ctx, gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			cfg, err := config.Load(rc.dataDir)
			if err != nil {
				return err
			}

			if strings.TrimSpace(runtimeName) == "" && strings.TrimSpace(cmdTemplate) != "" {
				runtimeName = "exec"
			}

			repoRoot := repo
			if strings.TrimSpace(repoRoot) == "" {
				repoRoot = rc.repoDir
			}
			absRepo, _ := filepath.Abs(repoRoot)

			var api runner.API
			switch {
			case rc.client != nil:
				api = runner.NewClientAPI(rc.client)

			case serve:
				rc.router.ShadowRates = cfg.ToShadowRates()
				srvCtx, cancelSrv := context.WithCancel(ctx)
				defer cancelSrv()
				rc.router.StartReaper(srvCtx, 5*time.Second)

				var listenAddr string
				if cmd.Flags().Changed("port") && port == 0 {
					listenAddr = "127.0.0.1:0"
				} else {
					listenAddr, err = resolveServeAddr("", false, port, cmd.Flags().Changed("port"), cfg.ServePort)
					if err != nil {
						return err
					}
				}

				ln, err := net.Listen("tcp", listenAddr)
				if err != nil {
					return fmt.Errorf("listen %s: %w", listenAddr, err)
				}
				boundAddr := ln.Addr().String()

				infoPath := filepath.Join(rc.dataDir, "daemon.json")
				infoBytes, _ := json.MarshalIndent(client.DaemonInfo{
					Addr:  boundAddr,
					PID:   os.Getpid(),
					Token: gf.Token,
				}, "", "  ")
				_ = os.WriteFile(infoPath, infoBytes, 0o600)
				defer os.Remove(infoPath)

				srv := server.New(rc.engine, rc.router, gf.Token, true)
				httpSrv := &http.Server{Handler: srv.Handler()}
				serveDone := make(chan struct{})
				go func() {
					defer close(serveDone)
					_ = httpSrv.Serve(ln)
				}()
				defer func() {
					shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					_ = httpSrv.Shutdown(shutCtx)
					<-serveDone
				}()

				fmt.Fprintf(os.Stderr, "dag ephemeral server listening on http://%s (data: %s, ui: true)\n", boundAddr, rc.dataDir)
				api = runner.NewClientAPI(client.New(boundAddr, gf.Token))

			default:
				rc.router.ShadowRates = cfg.ToShadowRates()
				rc.router.StartReaper(ctx, 5*time.Second)
				api = runner.NewLocalAPI(rc.engine, rc.router)
			}

			pool, err := runner.NewPool(api, runner.PoolConfig{
				GraphID:         graphID,
				PlanPath:        planPath,
				RepoRoot:        absRepo,
				Concurrency:     concurrency,
				RuntimeOverride: runtimeName,
				ModelOverride:   modelName,
				FastModel:       fastModel,
				StandardModel:   standardModel,
				FrontierModel:   frontierModel,
				VerifierRuntime: verifierRuntime,
				VerifierModel:   verifierModel,
				CmdTemplate:     cmdTemplate,
				Sandbox:         sandbox,
				ExtraArgs:       extraArgs,
				NoVerify:        noVerify,
				ApplyOnSuccess:  apply,
				Timeout:         timeout,
				TierConfig:      cfg,
				BackendFactory:  runner.NewBackend,
				Prompter:        runner.NewDefaultPrompter(),
				LogWriter:       os.Stderr,
			})
			if err != nil {
				return err
			}

			summary, runErr := pool.Run(ctx)
			if summary != nil {
				printOutput(gf, summary, func() {
					fmt.Printf("Graph %q finished: status=%s | nodes=%d/%d done | duration=%.2fs\n",
						summary.GraphID, summary.Status, summary.DoneNodes, summary.TotalNodes, summary.DurationSec)
					if len(summary.FailedNodes) > 0 {
						fmt.Printf("  failed: %s\n", strings.Join(summary.FailedNodes, ", "))
					}
					if len(summary.BlockedNodes) > 0 {
						fmt.Printf("  blocked: %s\n", strings.Join(summary.BlockedNodes, ", "))
					}
					if summary.Utilization != nil {
						u := summary.Utilization
						fmt.Printf("  utilization: mode=%s | runs=%d | compute=%ds | actual=$%.4f | shadow=~$%.4f\n",
							u.BillingMode, u.TotalAttempts, u.TotalComputeSec, u.ActualSpentUSD, u.ShadowSpentUSD)
					}
					if summary.AppliedBranch != "" {
						fmt.Printf("  applied branch: %s\n", summary.AppliedBranch)
					}
				})
			}
			return runErr
		},
	}

	cmd.Flags().StringVar(&graphID, "graph", "", "Target graph ID (defaults to plan filename when plan.yaml is given)")
	cmd.Flags().StringVar(&repo, "repo", "", "Git repository root (defaults to workspace containing .dag)")
	cmd.Flags().IntVarP(&concurrency, "concurrency", "j", 4, "Maximum concurrent headless worker slots")
	cmd.Flags().StringVar(&runtimeName, "runtime", "", "Override agent runtime backend (agy|claude|codex|exec)")
	cmd.Flags().StringVar(&modelName, "model", "", "Override model identifier for all tiers")
	cmd.Flags().StringVar(&fastModel, "fast-model", "", "Override model identifier for fast tier")
	cmd.Flags().StringVar(&standardModel, "standard-model", "", "Override model identifier for standard tier")
	cmd.Flags().StringVar(&frontierModel, "frontier-model", "", "Override model identifier for frontier tier")
	cmd.Flags().StringVar(&verifierRuntime, "verifier-runtime", "", "Override runtime backend for semantic verifier workers")
	cmd.Flags().StringVar(&verifierModel, "verifier-model", "", "Override model identifier for semantic verifier workers")
	cmd.Flags().StringVar(&cmdTemplate, "cmd", "", "Shell command template for the exec runtime backend")
	cmd.Flags().BoolVar(&sandbox, "sandbox", false, "Run agent backends in sandboxed mode where supported")
	cmd.Flags().StringSliceVar(&extraArgs, "extra-args", nil, "Extra CLI arguments forwarded to the agent backend")
	cmd.Flags().BoolVar(&noVerify, "no-verify", false, "Disable semantic verifier workers in the pool")
	cmd.Flags().BoolVar(&serve, "serve", false, "Start an ephemeral embedded dag serve HTTP/WebSocket/UI server if no daemon is running")
	cmd.Flags().IntVarP(&port, "port", "p", config.DefaultServePort, "Listen TCP port for --serve (1..65535; 0 for ephemeral port)")
	cmd.Flags().BoolVar(&apply, "apply", false, "Automatically apply final git output ref (dag git apply) on success")
	cmd.Flags().DurationVar(&timeout, "timeout", 0, "Optional overall timeout for the run (e.g. 30m)")
	return cmd
}

func cmdRunWorker(gf *globalFlags) *cobra.Command {
	var (
		graphID     string
		role        string
		tier        string
		runtimeName string
		modelName   string
		capsCSV     string
		workerID    string
		once        bool
		maxTasks    int
		waitDur     time.Duration
		cmdTemplate string
		sandbox     bool
		extraArgs   []string
	)

	cmd := &cobra.Command{
		Use:   "run-worker",
		Short: "Run a single headless dag worker loop claiming and executing tasks",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()

			leaseRole := model.LeaseRole(strings.ToLower(strings.TrimSpace(role)))
			if leaseRole == "" {
				leaseRole = model.LeaseRoleExecutor
			}
			if leaseRole != model.LeaseRoleExecutor && leaseRole != model.LeaseRoleVerifier && leaseRole != runner.RoleBoth {
				return model.NewValidationError("invalid --role %q (expected executor|verifier|both)", role)
			}

			rawTier := strings.ToLower(strings.TrimSpace(tier))
			if rawTier == "" {
				rawTier = string(model.TierStandard)
			}
			parsedTier := model.Tier(rawTier)
			if !parsedTier.Valid() {
				return model.NewValidationError("invalid --tier %q (expected fast|standard|frontier)", tier)
			}

			rc, err := openRuntime(ctx, gf, false)
			if err != nil {
				return err
			}
			defer rc.Close()

			cfg, err := config.Load(rc.dataDir)
			if err != nil {
				return err
			}

			if strings.TrimSpace(runtimeName) == "" && strings.TrimSpace(cmdTemplate) != "" {
				runtimeName = "exec"
			}
			effRuntime, effModel := runner.ResolveTierAgent(cfg, parsedTier, runtimeName, modelName, "", "", "")

			var caps []string
			for _, c := range strings.Split(capsCSV, ",") {
				if trimmed := strings.TrimSpace(c); trimmed != "" {
					caps = append(caps, trimmed)
				}
			}

			var api runner.API
			if rc.client != nil {
				api = runner.NewClientAPI(rc.client)
			} else {
				rc.router.ShadowRates = cfg.ToShadowRates()
				rc.router.StartReaper(ctx, 5*time.Second)
				api = runner.NewLocalAPI(rc.engine, rc.router)
			}

			w, err := runner.NewWorker(api, runner.WorkerConfig{
				GraphID:        graphID,
				WorkerID:       workerID,
				Role:           leaseRole,
				Tier:           parsedTier,
				Runtime:        effRuntime,
				Model:          effModel,
				Caps:           caps,
				Wait:           waitDur,
				Once:           once,
				MaxTasks:       maxTasks,
				Sandbox:        sandbox,
				ExtraArgs:      extraArgs,
				CmdTemplate:    cmdTemplate,
				BackendFactory: runner.NewBackend,
				Prompter:       runner.NewDefaultPrompter(),
				LogWriter:      os.Stderr,
			})
			if err != nil {
				return err
			}

			return w.Run(ctx)
		},
	}

	cmd.Flags().StringVar(&graphID, "graph", "", "Optional graph ID filter")
	cmd.Flags().StringVar(&role, "role", "executor", "Worker role: executor|verifier|both")
	cmd.Flags().StringVar(&tier, "tier", "standard", "Worker tier: fast|standard|frontier")
	cmd.Flags().StringVar(&runtimeName, "runtime", "", "Agent runtime backend (agy|claude|codex|exec; defaults to .dag/config.json tier default)")
	cmd.Flags().StringVar(&modelName, "model", "", "Model identifier (defaults to .dag/config.json tier default)")
	cmd.Flags().StringVar(&capsCSV, "caps", "", "Comma-separated worker capabilities")
	cmd.Flags().StringVar(&workerID, "worker-id", "", "Stable worker ID (auto-generated if omitted)")
	cmd.Flags().BoolVar(&once, "once", false, "Exit after completing a single task")
	cmd.Flags().IntVar(&maxTasks, "max-tasks", 0, "Exit after completing N tasks (0 = unlimited)")
	cmd.Flags().DurationVar(&waitDur, "wait", 30*time.Second, "Long-poll duration waiting for matching work")
	cmd.Flags().StringVar(&cmdTemplate, "cmd", "", "Shell command template for the exec runtime backend")
	cmd.Flags().BoolVar(&sandbox, "sandbox", false, "Run agent backend in sandboxed mode where supported")
	cmd.Flags().StringSliceVar(&extraArgs, "extra-args", nil, "Extra CLI arguments forwarded to the agent backend")
	return cmd
}
