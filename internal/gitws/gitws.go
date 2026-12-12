package gitws

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

// RepoInfo describes a resolved local Git repository.
type RepoInfo struct {
	RepoRoot   string
	BaseCommit string
}

// MergeResult is the result of an in-memory git merge-tree operation.
type MergeResult struct {
	Clean          bool
	CommitSHA      string
	TreeSHA        string
	ConflictFiles  []string
	ConflictOutput string
}

// CommitResult is produced when pinning a worktree attempt to a GC-safe ref.
type CommitResult struct {
	CommitSHA    string   `json:"commit_sha"`
	TreeSHA      string   `json:"tree_sha"`
	BaseSHA      string   `json:"base_sha"`
	ChangedFiles []string `json:"changed_files"`
	RefName      string   `json:"ref_name"`
}

// Manager performs isolated Git operations without mutating the user's main working tree.
type Manager struct{}

func NewManager() *Manager {
	return &Manager{}
}

func runGit(ctx context.Context, dir string, extraEnv []string, args ...string) (string, string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	env := append(os.Environ(),
		"GIT_TERMINAL_PROMPT=0",
		"GIT_AUTHOR_NAME=dag-orchestrator",
		"GIT_AUTHOR_EMAIL=dag@local",
		"GIT_COMMITTER_NAME=dag-orchestrator",
		"GIT_COMMITTER_EMAIL=dag@local",
	)
	env = append(env, extraEnv...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

// ResolveRepo finds the git top-level directory and current HEAD SHA.
func (m *Manager) ResolveRepo(ctx context.Context, dir string) (*RepoInfo, error) {
	out, stderr, err := runGit(ctx, dir, nil, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, fmt.Errorf("not a git repository (%s): %s", dir, strings.TrimSpace(stderr))
	}
	root := strings.TrimSpace(out)
	head, stderr, err := runGit(ctx, root, nil, "rev-parse", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("resolve HEAD in %s: %s", root, strings.TrimSpace(stderr))
	}
	return &RepoInfo{
		RepoRoot:   root,
		BaseCommit: strings.TrimSpace(head),
	}, nil
}

// ComputeBaseCommit computes the starting commit for a node with 0, 1, or N upstream git_tree commits.
// Uses in-memory `git merge-tree --write-tree` (Git >= 2.38) with zero working-tree mutation.
func (m *Manager) ComputeBaseCommit(ctx context.Context, repoRoot, graphID, nodeID, baseCommit string, parentCommits []string) (*MergeResult, error) {
	// Deduplicate parent commits while preserving order
	seen := make(map[string]bool)
	unique := make([]string, 0, len(parentCommits))
	for _, c := range parentCommits {
		c = strings.TrimSpace(c)
		if c != "" && !seen[c] {
			seen[c] = true
			unique = append(unique, c)
		}
	}

	if len(unique) == 0 {
		if baseCommit == "" {
			info, err := m.ResolveRepo(ctx, repoRoot)
			if err != nil {
				return nil, err
			}
			baseCommit = info.BaseCommit
		}
		tree, err := m.treeForCommit(ctx, repoRoot, baseCommit)
		if err != nil {
			return nil, err
		}
		return &MergeResult{Clean: true, CommitSHA: baseCommit, TreeSHA: tree}, nil
	}

	if len(unique) == 1 {
		tree, err := m.treeForCommit(ctx, repoRoot, unique[0])
		if err != nil {
			return nil, err
		}
		return &MergeResult{Clean: true, CommitSHA: unique[0], TreeSHA: tree}, nil
	}

	// Iteratively merge unique[0] with unique[1..n-1] using in-memory merge-tree
	currCommit := unique[0]
	var currTree string
	for i := 1; i < len(unique); i++ {
		nextCommit := unique[i]
		stdout, stderr, err := runGit(ctx, repoRoot, nil, "merge-tree", "--write-tree", "--messages", currCommit, nextCommit)
		lines := splitLines(stdout)
		if err != nil {
			// Exit code 1 indicates merge conflict in git merge-tree --write-tree
			conflicts := parseMergeTreeConflicts(stdout)
			msg := strings.TrimSpace(stdout + "\n" + stderr)
			return &MergeResult{
				Clean:          false,
				ConflictFiles:  conflicts,
				ConflictOutput: msg,
			}, nil
		}
		if len(lines) == 0 {
			return nil, fmt.Errorf("unexpected empty merge-tree output: %s", stderr)
		}
		currTree = strings.TrimSpace(lines[0])
		// Create synthetic merge commit via commit-tree
		commitMsg := fmt.Sprintf("dag: merge parents for %s/%s", graphID, nodeID)
		commitOut, commitErr, err := runGit(ctx, repoRoot, nil,
			"commit-tree", currTree, "-p", currCommit, "-p", nextCommit, "-m", commitMsg)
		if err != nil {
			return nil, fmt.Errorf("commit-tree failed: %s (%w)", strings.TrimSpace(commitErr), err)
		}
		currCommit = strings.TrimSpace(commitOut)
	}

	return &MergeResult{
		Clean:     true,
		CommitSHA: currCommit,
		TreeSHA:   currTree,
	}, nil
}

// TestApplyChanges performs an in-memory 3-way apply of (prevBaseSHA..prevCommitSHA) onto newBaseSHA
// using `git merge-tree --write-tree --merge-base <prevBaseSHA> <newBaseSHA> <prevCommitSHA>`.
func (m *Manager) TestApplyChanges(ctx context.Context, repoRoot, prevBaseSHA, prevCommitSHA, newBaseSHA string) (*MergeResult, error) {
	stdout, stderr, err := runGit(ctx, repoRoot, nil,
		"merge-tree", "--write-tree", "--merge-base", prevBaseSHA, newBaseSHA, prevCommitSHA)
	if err != nil {
		return &MergeResult{
			Clean:          false,
			ConflictFiles:  parseMergeTreeConflicts(stdout),
			ConflictOutput: strings.TrimSpace(stdout + "\n" + stderr),
		}, nil
	}
	lines := splitLines(stdout)
	if len(lines) == 0 {
		return nil, fmt.Errorf("empty merge-tree output during TestApplyChanges")
	}
	treeSHA := strings.TrimSpace(lines[0])
	commitOut, commitErr, err := runGit(ctx, repoRoot, nil,
		"commit-tree", treeSHA, "-p", newBaseSHA, "-m", "dag: reverify fast-path apply")
	if err != nil {
		return nil, fmt.Errorf("commit-tree failed: %s (%w)", strings.TrimSpace(commitErr), err)
	}
	return &MergeResult{
		Clean:     true,
		CommitSHA: strings.TrimSpace(commitOut),
		TreeSHA:   treeSHA,
	}, nil
}

// CreateWorktree provisions an isolated ephemeral git worktree for a node attempt.
func (m *Manager) CreateWorktree(ctx context.Context, repoRoot, dataDir, graphID, nodeID string, attempt int, baseSHA string) (worktreePath, branchName string, err error) {
	wtRoot := filepath.Join(dataDir, "worktrees")
	if err := os.MkdirAll(wtRoot, 0o755); err != nil {
		return "", "", err
	}
	dirName := fmt.Sprintf("%s-%s-a%d", sanitizeSegment(graphID), sanitizeSegment(nodeID), attempt)
	worktreePath = filepath.Join(wtRoot, dirName)
	branchName = fmt.Sprintf("dag/%s/%s/a%d", sanitizeSegment(graphID), sanitizeSegment(nodeID), attempt)

	// Clean any leftover directory from a previous crash
	if _, statErr := os.Stat(worktreePath); statErr == nil {
		_ = m.RemoveWorktree(ctx, repoRoot, worktreePath)
	}

	_, stderr, err := runGit(ctx, repoRoot, nil, "worktree", "add", "-B", branchName, worktreePath, baseSHA)
	if err != nil {
		return "", "", fmt.Errorf("git worktree add failed: %s (%w)", strings.TrimSpace(stderr), err)
	}
	return worktreePath, branchName, nil
}

// CreateTempWorktree creates a detached temporary worktree at commitSHA for running deterministic tests.
func (m *Manager) CreateTempWorktree(ctx context.Context, repoRoot, dataDir, tag, commitSHA string) (string, error) {
	wtRoot := filepath.Join(dataDir, "worktrees")
	if err := os.MkdirAll(wtRoot, 0o755); err != nil {
		return "", err
	}
	wtPath := filepath.Join(wtRoot, "tmp-"+sanitizeSegment(tag))
	if _, statErr := os.Stat(wtPath); statErr == nil {
		_ = m.RemoveWorktree(ctx, repoRoot, wtPath)
	}
	_, stderr, err := runGit(ctx, repoRoot, nil, "worktree", "add", "--detach", wtPath, commitSHA)
	if err != nil {
		return "", fmt.Errorf("git temp worktree add failed: %s (%w)", strings.TrimSpace(stderr), err)
	}
	return wtPath, nil
}

// CreateConflictWorktree creates a worktree at parentCommits[0] and attempts git merge with the remaining
// parents so conflict markers are left in place for a fallback coding agent to resolve.
func (m *Manager) CreateConflictWorktree(ctx context.Context, repoRoot, dataDir, graphID, nodeID string, attempt int, parentCommits []string) (worktreePath, branchName string, err error) {
	if len(parentCommits) == 0 {
		return "", "", fmt.Errorf("no parent commits for conflict worktree")
	}
	worktreePath, branchName, err = m.CreateWorktree(ctx, repoRoot, dataDir, graphID, nodeID, attempt, parentCommits[0])
	if err != nil {
		return "", "", err
	}
	for i := 1; i < len(parentCommits); i++ {
		// Intentionally ignore exit code 1 (merge conflict) because we want conflict markers in the worktree!
		_, _, _ = runGit(ctx, worktreePath, nil, "merge", "--no-commit", "--no-ff", parentCommits[i])
	}
	return worktreePath, branchName, nil
}

// CommitWorktree stages and commits any uncommitted changes in worktreePath, pins a GC-safe ref,
// and computes the list of changed files relative to baseSHA.
func (m *Manager) CommitWorktree(ctx context.Context, repoRoot, worktreePath, graphID, nodeID string, attempt int, baseSHA, message string) (*CommitResult, error) {
	if message == "" {
		message = fmt.Sprintf("dag(%s/%s): attempt %d", graphID, nodeID, attempt)
	}

	// Stage all changes (including untracked files)
	if _, stderr, err := runGit(ctx, worktreePath, nil, "add", "-A"); err != nil {
		return nil, fmt.Errorf("git add -A: %s (%w)", strings.TrimSpace(stderr), err)
	}

	// Check if there is an active merge state or staged changes
	statusOut, _, _ := runGit(ctx, worktreePath, nil, "status", "--porcelain")
	mergeHeadPath := filepath.Join(worktreePath, ".git")
	inMerge := false
	if _, _, err := runGit(ctx, worktreePath, nil, "rev-parse", "-q", "--verify", "MERGE_HEAD"); err == nil {
		inMerge = true
	}
	_ = mergeHeadPath

	if strings.TrimSpace(statusOut) != "" || inMerge {
		if _, stderr, err := runGit(ctx, worktreePath, nil, "commit", "--allow-empty", "-m", message); err != nil {
			return nil, fmt.Errorf("git commit: %s (%w)", strings.TrimSpace(stderr), err)
		}
	}

	headOut, stderr, err := runGit(ctx, worktreePath, nil, "rev-parse", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("git rev-parse HEAD: %s (%w)", strings.TrimSpace(stderr), err)
	}
	commitSHA := strings.TrimSpace(headOut)

	treeSHA, err := m.treeForCommit(ctx, repoRoot, commitSHA)
	if err != nil {
		return nil, err
	}

	refName := fmt.Sprintf("refs/dag/%s/%s/a%d", sanitizeSegment(graphID), sanitizeSegment(nodeID), attempt)
	if _, stderr, err := runGit(ctx, repoRoot, nil, "update-ref", refName, commitSHA); err != nil {
		return nil, fmt.Errorf("git update-ref %s: %s (%w)", refName, strings.TrimSpace(stderr), err)
	}

	changed, err := m.DiffChangedFiles(ctx, repoRoot, baseSHA, commitSHA)
	if err != nil {
		return nil, err
	}

	return &CommitResult{
		CommitSHA:    commitSHA,
		TreeSHA:      treeSHA,
		BaseSHA:      baseSHA,
		ChangedFiles: changed,
		RefName:      refName,
	}, nil
}

// PinCommit pins an existing synthetic commit (e.g. from zero-token merge) to a GC-safe ref.
func (m *Manager) PinCommit(ctx context.Context, repoRoot, graphID, nodeID string, attempt int, baseSHA, commitSHA string) (*CommitResult, error) {
	treeSHA, err := m.treeForCommit(ctx, repoRoot, commitSHA)
	if err != nil {
		return nil, err
	}
	refName := fmt.Sprintf("refs/dag/%s/%s/a%d", sanitizeSegment(graphID), sanitizeSegment(nodeID), attempt)
	if _, stderr, err := runGit(ctx, repoRoot, nil, "update-ref", refName, commitSHA); err != nil {
		return nil, fmt.Errorf("git update-ref %s: %s (%w)", refName, strings.TrimSpace(stderr), err)
	}
	changed, err := m.DiffChangedFiles(ctx, repoRoot, baseSHA, commitSHA)
	if err != nil {
		return nil, err
	}
	return &CommitResult{
		CommitSHA:    commitSHA,
		TreeSHA:      treeSHA,
		BaseSHA:      baseSHA,
		ChangedFiles: changed,
		RefName:      refName,
	}, nil
}

// CaptureDirtyDiff returns the unified diff of any uncommitted or committed progress in a running worktree.
func (m *Manager) CaptureDirtyDiff(ctx context.Context, worktreePath, baseSHA string) (string, error) {
	if worktreePath == "" {
		return "", nil
	}
	if _, err := os.Stat(worktreePath); err != nil {
		return "", nil
	}
	// Stage intent-to-add for untracked files? Safer to just diff against baseSHA + list untracked.
	target := baseSHA
	if target == "" {
		target = "HEAD"
	}
	out, _, err := runGit(ctx, worktreePath, nil, "diff", target)
	if err != nil {
		return "", err
	}
	return out, nil
}

// RemoveWorktree removes an ephemeral worktree cleanly.
func (m *Manager) RemoveWorktree(ctx context.Context, repoRoot, worktreePath string) error {
	if worktreePath == "" {
		return nil
	}
	_, _, err := runGit(ctx, repoRoot, nil, "worktree", "remove", "--force", worktreePath)
	if err != nil {
		_ = os.RemoveAll(worktreePath)
	}
	_, _, _ = runGit(ctx, repoRoot, nil, "worktree", "prune")
	return nil
}

// DiffChangedFiles lists changed files between baseSHA and targetSHA.
func (m *Manager) DiffChangedFiles(ctx context.Context, repoRoot, baseSHA, targetSHA string) ([]string, error) {
	if baseSHA == "" || targetSHA == "" || baseSHA == targetSHA {
		return []string{}, nil
	}
	out, stderr, err := runGit(ctx, repoRoot, nil, "diff", "--name-only", baseSHA, targetSHA)
	if err != nil {
		return nil, fmt.Errorf("git diff --name-only: %s (%w)", strings.TrimSpace(stderr), err)
	}
	lines := splitLines(out)
	res := make([]string, 0, len(lines))
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if l != "" {
			res = append(res, filepath.ToSlash(l))
		}
	}
	return res, nil
}

// DiffPatch returns the unified diff between baseSHA and targetSHA.
func (m *Manager) DiffPatch(ctx context.Context, repoRoot, baseSHA, targetSHA string) (string, error) {
	if baseSHA == "" || targetSHA == "" {
		return "", nil
	}
	out, stderr, err := runGit(ctx, repoRoot, nil, "diff", baseSHA, targetSHA)
	if err != nil {
		return "", fmt.Errorf("git diff: %s (%w)", strings.TrimSpace(stderr), err)
	}
	return out, nil
}

// UpdateOutputRef updates refs/heads/dag-out/<graphID> to commitSHA without touching HEAD.
func (m *Manager) UpdateOutputRef(ctx context.Context, repoRoot, graphID, commitSHA string) (string, error) {
	ref := fmt.Sprintf("refs/heads/dag-out/%s", sanitizeSegment(graphID))
	if _, stderr, err := runGit(ctx, repoRoot, nil, "update-ref", ref, commitSHA); err != nil {
		return "", fmt.Errorf("update output ref %s: %s (%w)", ref, strings.TrimSpace(stderr), err)
	}
	return ref, nil
}

// ApplyOutputRef merges or fast-forwards refs/heads/<branch> into the repository's current HEAD.
func (m *Manager) ApplyOutputRef(ctx context.Context, repoRoot, branch string) (string, error) {
	out, stderr, err := runGit(ctx, repoRoot, nil, "merge", "--ff-only", branch)
	if err == nil {
		return strings.TrimSpace(out), nil
	}
	// Fallback to regular merge if not fast-forwardable
	out2, stderr2, err2 := runGit(ctx, repoRoot, nil, "merge", "--no-edit", branch)
	if err2 != nil {
		return "", fmt.Errorf("apply branch %s failed: %s (%s)", branch, strings.TrimSpace(stderr2), strings.TrimSpace(stderr))
	}
	return strings.TrimSpace(out2), nil
}

func (m *Manager) treeForCommit(ctx context.Context, repoRoot, commitSHA string) (string, error) {
	out, stderr, err := runGit(ctx, repoRoot, nil, "rev-parse", commitSHA+"^{tree}")
	if err != nil {
		return "", fmt.Errorf("resolve tree for %s: %s (%w)", commitSHA, strings.TrimSpace(stderr), err)
	}
	return strings.TrimSpace(out), nil
}

var conflictFileRe = regexp.MustCompile(`CONFLICT \([^)]+\): .*? in ([^\s]+)`)
var mergeConflictInfoRe = regexp.MustCompile(`^[0-9]{6}\s+[0-9a-f]{40}\s+[123]\t(.+)$`)

func parseMergeTreeConflicts(stdout string) []string {
	seen := make(map[string]bool)
	var files []string
	for _, line := range splitLines(stdout) {
		if m := mergeConflictInfoRe.FindStringSubmatch(line); len(m) == 2 {
			f := strings.TrimSpace(m[1])
			if f != "" && !seen[f] {
				seen[f] = true
				files = append(files, f)
			}
			continue
		}
		if m := conflictFileRe.FindStringSubmatch(line); len(m) == 2 {
			f := strings.TrimSpace(m[1])
			if f != "" && !seen[f] {
				seen[f] = true
				files = append(files, f)
			}
		}
	}
	return files
}

func splitLines(s string) []string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	if s == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(s, "\n"), "\n")
}

var unsafeSegRe = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

func sanitizeSegment(s string) string {
	s = unsafeSegRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-.")
	if s == "" {
		return "x"
	}
	return s
}
