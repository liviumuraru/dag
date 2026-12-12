package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
	"github.com/spf13/cobra"
)

func cmdConfig(gf *globalFlags) *cobra.Command {
	cfgCmd := &cobra.Command{
		Use:   "config",
		Short: "View and customize default task tier agents (fast, standard, frontier)",
	}

	showCmd := &cobra.Command{
		Use:   "show",
		Short: "Display configured default agents/models per task tier",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataDir, _ := resolveDataDir(gf.DataDir)
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			printOutput(gf, cfg, func() {
				printTierConfigTable(os.Stdout, cfg)
			})
			return nil
		},
	}

	var tierStr, modelName, runtimeName string
	var shadowUSD float64
	setCmd := &cobra.Command{
		Use:   "set",
		Short: "Set the default model, runtime, or shadow USD rate for a task tier",
		RunE: func(cmd *cobra.Command, args []string) error {
			t := model.Tier(strings.ToLower(strings.TrimSpace(tierStr)))
			if !t.Valid() {
				return model.NewValidationError("invalid --tier %q (expected fast|standard|frontier)", tierStr)
			}
			dataDir, _ := resolveDataDir(gf.DataDir)
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			cur := cfg.TierAgents[string(t)]
			if strings.TrimSpace(modelName) != "" {
				cur.Model = strings.TrimSpace(modelName)
			}
			if strings.TrimSpace(runtimeName) != "" {
				cur.Runtime = strings.TrimSpace(runtimeName)
			}
			if cmd.Flags().Changed("shadow-usd") {
				if shadowUSD < 0 {
					return model.NewValidationError("--shadow-usd must be >= 0")
				}
				cur.ShadowUSDPerRun = shadowUSD
			}
			cfg.TierAgents[string(t)] = cur
			if err := config.Save(dataDir, cfg); err != nil {
				return err
			}
			printOutput(gf, cfg, func() {
				fmt.Printf("Updated %s tier -> %s (%s, ~$%.4f/run)\n", t, cur.Model, cur.Runtime, cur.ShadowUSDPerRun)
			})
			return nil
		},
	}
	setCmd.Flags().StringVar(&tierStr, "tier", "", "Task tier: fast|standard|frontier")
	setCmd.Flags().StringVar(&modelName, "model", "", "Default model name (e.g. gemini-4-hydrogen, gemini-4-neon, claude-sonnet)")
	setCmd.Flags().StringVar(&runtimeName, "runtime", "", "Default agent runtime (e.g. agy, claude, codex, cli)")
	setCmd.Flags().Float64Var(&shadowUSD, "shadow-usd", 0, "Estimated shadow USD per subscription run")
	_ = setCmd.MarkFlagRequired("tier")

	editCmd := &cobra.Command{
		Use:     "edit",
		Aliases: []string{"tiers"},
		Short:   "Interactively customize default models for fast, standard, and frontier tiers",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataDir, _ := resolveDataDir(gf.DataDir)
			cfg, err := config.Load(dataDir)
			if err != nil {
				return err
			}
			if err := promptTierModels(os.Stdin, os.Stderr, cfg); err != nil {
				return err
			}
			if err := config.Save(dataDir, cfg); err != nil {
				return err
			}
			printOutput(gf, cfg, func() {
				fmt.Println("Saved tier agent defaults:")
				printTierConfigTable(os.Stdout, cfg)
			})
			return nil
		},
	}

	resetCmd := &cobra.Command{
		Use:   "reset",
		Short: "Reset tier agent configuration to defaults",
		RunE: func(cmd *cobra.Command, args []string) error {
			dataDir, _ := resolveDataDir(gf.DataDir)
			cfg := config.DefaultConfig()
			if err := config.Save(dataDir, cfg); err != nil {
				return err
			}
			printOutput(gf, cfg, func() {
				fmt.Println("Reset tier agent configuration to defaults:")
				printTierConfigTable(os.Stdout, cfg)
			})
			return nil
		},
	}

	cfgCmd.AddCommand(showCmd, setCmd, editCmd, resetCmd)
	return cfgCmd
}

func promptTierModels(in io.Reader, out io.Writer, cfg *config.Config) error {
	if cfg.TierAgents == nil {
		cfg.TierAgents = config.DefaultConfig().TierAgents
	}
	reader := bufio.NewReader(in)
	fmt.Fprintln(out, "Configure default models for task tiers (press Enter to keep default):")

	order := []model.Tier{model.TierFast, model.TierStandard, model.TierFrontier}
	for _, tier := range order {
		cur := cfg.TierAgents[string(tier)]
		fmt.Fprintf(out, "  %-8s tier model [%s]: ", tier, cur.Model)
		line, err := reader.ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		val := strings.TrimSpace(line)
		if val != "" {
			cur.Model = val
		}
		cfg.TierAgents[string(tier)] = cur
		if err == io.EOF {
			break
		}
	}
	return nil
}

func printTierConfigTable(w io.Writer, cfg *config.Config) {
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIER\tRUNTIME\tMODEL\tSHADOW_USD_PER_RUN")
	for _, tier := range []string{"fast", "standard", "frontier"} {
		a := cfg.TierAgents[tier]
		fmt.Fprintf(tw, "%s\t%s\t%s\t$%.4f\n", tier, a.Runtime, a.Model, a.ShadowUSDPerRun)
	}
	_ = tw.Flush()
}

func isInteractiveTerminal(f *os.File) bool {
	if f == nil {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}
