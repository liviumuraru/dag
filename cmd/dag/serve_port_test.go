package main

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/liviumuraru/dag/internal/config"
	"github.com/liviumuraru/dag/internal/model"
)

func TestResolveServeAddr(t *testing.T) {
	cases := []struct {
		name         string
		addrFlag     string
		addrChanged  bool
		portFlag     int
		portChanged  bool
		cfgServePort int
		want         string
		wantValErr   bool
	}{
		{
			name:         "default_when_nothing_set_and_cfg_zero",
			addrFlag:     "127.0.0.1:7474",
			portFlag:     7474,
			cfgServePort: 0,
			want:         "127.0.0.1:7474",
		},
		{
			name:         "default_when_cfg_negative",
			addrFlag:     "127.0.0.1:7474",
			portFlag:     7474,
			cfgServePort: -1,
			want:         "127.0.0.1:7474",
		},
		{
			name:         "uses_config_serve_port_when_no_flags_set",
			addrFlag:     "127.0.0.1:7474",
			portFlag:     7474,
			cfgServePort: 8484,
			want:         "127.0.0.1:8484",
		},
		{
			name:         "port_flag_overrides_config",
			addrFlag:     "127.0.0.1:7474",
			portFlag:     9090,
			portChanged:  true,
			cfgServePort: 8484,
			want:         "127.0.0.1:9090",
		},
		{
			name:         "addr_flag_overrides_config",
			addrFlag:     "0.0.0.0:7575",
			addrChanged:  true,
			portFlag:     7474,
			cfgServePort: 8484,
			want:         "0.0.0.0:7575",
		},
		{
			name:         "both_addr_with_port_and_port_flag",
			addrFlag:     "0.0.0.0:7474",
			addrChanged:  true,
			portFlag:     8080,
			portChanged:  true,
			cfgServePort: 8484,
			want:         "0.0.0.0:8080",
		},
		{
			name:         "both_addr_host_only_and_port_flag",
			addrFlag:     "0.0.0.0",
			addrChanged:  true,
			portFlag:     8080,
			portChanged:  true,
			cfgServePort: 7474,
			want:         "0.0.0.0:8080",
		},
		{
			name:         "both_ipv6_addr_and_port_flag",
			addrFlag:     "[::1]:7474",
			addrChanged:  true,
			portFlag:     8080,
			portChanged:  true,
			cfgServePort: 7474,
			want:         "[::1]:8080",
		},
		{
			name:         "both_ipv6_host_only_and_port_flag",
			addrFlag:     "::1",
			addrChanged:  true,
			portFlag:     8080,
			portChanged:  true,
			cfgServePort: 7474,
			want:         "[::1]:8080",
		},
		{
			name:         "both_wildcard_port_addr_and_port_flag",
			addrFlag:     ":7474",
			addrChanged:  true,
			portFlag:     8080,
			portChanged:  true,
			cfgServePort: 7474,
			want:         ":8080",
		},
		{
			name:         "invalid_port_zero",
			portFlag:     0,
			portChanged:  true,
			cfgServePort: 7474,
			wantValErr:   true,
		},
		{
			name:         "invalid_port_negative",
			portFlag:     -10,
			portChanged:  true,
			cfgServePort: 7474,
			wantValErr:   true,
		},
		{
			name:         "invalid_port_above_65535",
			portFlag:     65536,
			portChanged:  true,
			cfgServePort: 7474,
			wantValErr:   true,
		},
		{
			name:         "invalid_empty_addr_only",
			addrFlag:     "   ",
			addrChanged:  true,
			cfgServePort: 7474,
			wantValErr:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveServeAddr(tc.addrFlag, tc.addrChanged, tc.portFlag, tc.portChanged, tc.cfgServePort)
			if tc.wantValErr {
				if err == nil {
					t.Fatalf("expected validation error, got addr=%q", got)
				}
				var vErr *model.ValidationError
				if !errors.As(err, &vErr) {
					t.Fatalf("expected *model.ValidationError, got %T: %v", err, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("resolveServeAddr = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCmdServePortShortFlag(t *testing.T) {
	cmd := cmdServe(&globalFlags{})
	pf := cmd.Flags().Lookup("port")
	if pf == nil {
		t.Fatalf("expected --port flag on dag serve")
	}
	if pf.Shorthand != "p" {
		t.Fatalf("expected -p shorthand for --port, got %q", pf.Shorthand)
	}
	if pf.DefValue != "7474" {
		t.Fatalf("expected default port 7474, got %q", pf.DefValue)
	}
	af := cmd.Flags().Lookup("addr")
	if af == nil || af.DefValue != "127.0.0.1:7474" {
		t.Fatalf("expected --addr default 127.0.0.1:7474, got %#v", af)
	}
}

func TestConfigSetPortAndShow(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), ".dag")
	gf := &globalFlags{DataDir: dataDir}

	// 1. `dag config set --port 8484` without --tier
	out, err := captureStdout(t, func() error {
		cmd := cmdConfig(gf)
		cmd.SetArgs([]string{"set", "--port", "8484"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("config set --port 8484: %v", err)
	}
	if !strings.Contains(out, "8484") {
		t.Fatalf("expected output to mention 8484, got %q", out)
	}

	loaded, err := config.Load(dataDir)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if loaded.ServePort != 8484 {
		t.Fatalf("expected persisted serve_port=8484, got %d", loaded.ServePort)
	}

	// 2. `dag config show` displays `Serve Port: 8484`
	showOut, err := captureStdout(t, func() error {
		cmd := cmdConfig(gf)
		cmd.SetArgs([]string{"show"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("config show: %v", err)
	}
	if !strings.Contains(showOut, "Serve Port: 8484") {
		t.Fatalf("expected 'Serve Port: 8484' in config show output, got:\n%s", showOut)
	}

	// 3. `dag config set --serve-port 8585 --tier fast --model fast-custom` updates both
	_, err = captureStdout(t, func() error {
		cmd := cmdConfig(gf)
		cmd.SetArgs([]string{"set", "--serve-port", "8585", "--tier", "fast", "--model", "fast-custom"})
		return cmd.Execute()
	})
	if err != nil {
		t.Fatalf("config set --serve-port + --tier: %v", err)
	}
	loaded, err = config.Load(dataDir)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if loaded.ServePort != 8585 {
		t.Fatalf("expected serve_port=8585, got %d", loaded.ServePort)
	}
	if loaded.TierAgents["fast"].Model != "fast-custom" {
		t.Fatalf("expected fast model=fast-custom, got %+v", loaded.TierAgents["fast"])
	}

	// 4. Invalid ports return ValidationError
	for _, bad := range []string{"0", "-1", "65536"} {
		_, err = captureStdout(t, func() error {
			cmd := cmdConfig(gf)
			cmd.SetArgs([]string{"set", "--port", bad})
			return cmd.Execute()
		})
		var vErr *model.ValidationError
		if !errors.As(err, &vErr) {
			t.Fatalf("expected *model.ValidationError for --port %s, got %T: %v", bad, err, err)
		}
	}

	// 5. Missing both --tier and --port returns ValidationError
	_, err = captureStdout(t, func() error {
		cmd := cmdConfig(gf)
		cmd.SetArgs([]string{"set"})
		return cmd.Execute()
	})
	var vErr *model.ValidationError
	if !errors.As(err, &vErr) {
		t.Fatalf("expected *model.ValidationError when neither --tier nor --port passed, got %T: %v", err, err)
	}
}
