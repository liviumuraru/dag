package skills

import (
	"embed"
	"fmt"
	"os"
	"path/filepath"
)

//go:embed dag-orchestrator/SKILL.md dag-worker/SKILL.md dag-verifier/SKILL.md
var FS embed.FS

// Names lists all built-in dag agent skill bundle names.
var Names = []string{"dag-orchestrator", "dag-worker", "dag-verifier"}

// InstallTo writes all embedded SKILL.md bundles into destDir/<skill>/SKILL.md.
func InstallTo(destDir string) ([]string, error) {
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return nil, fmt.Errorf("create skills dir %s: %w", destDir, err)
	}
	installed := make([]string, 0, len(Names))
	for _, name := range Names {
		data, err := FS.ReadFile(name + "/SKILL.md")
		if err != nil {
			return nil, fmt.Errorf("read embedded skill %s: %w", name, err)
		}
		skillDir := filepath.Join(destDir, name)
		if err := os.MkdirAll(skillDir, 0o755); err != nil {
			return nil, fmt.Errorf("create skill dir %s: %w", skillDir, err)
		}
		target := filepath.Join(skillDir, "SKILL.md")
		if err := os.WriteFile(target, data, 0o644); err != nil {
			return nil, fmt.Errorf("write skill %s: %w", target, err)
		}
		installed = append(installed, target)
	}
	return installed, nil
}
