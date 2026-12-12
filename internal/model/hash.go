package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path"
	"sort"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
)

// CanonicalJSON marshals v into deterministic canonical JSON (Go's encoding/json sorts map keys).
func CanonicalJSON(v any) ([]byte, error) {
	// Round-trip via interface{} when needed? Go's json.Marshal already sorts map keys and
	// preserves struct field order deterministically.
	return json.Marshal(v)
}

// SHA256Hex returns the lowercase hex SHA-256 digest of b.
func SHA256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// SpecHash computes sha256(canonical contract) ignoring transient hint_artifacts and priority
// (actually priority doesn't change the task semantics; wait: PLAN says sha256(canonical contract),
// so we hash the semantic contract excluding transient HintArtifacts).
func SpecHash(c Contract) string {
	c.Normalize()
	// Exclude transient HintArtifacts so hints from a split don't perturb spec identity unexpectedly.
	c.HintArtifacts = nil
	b, _ := CanonicalJSON(c)
	return SHA256Hex(b)
}

// InputDigestPair represents one bound incoming DATA input for digest calculation.
type InputDigestPair struct {
	ToInput      string `json:"to_input"`
	ArtifactHash string `json:"artifact_hash"`
}

// ComputeInputDigest computes sha256(spec_hash + sorted (to_input, artifact_hash) pairs).
func ComputeInputDigest(specHash string, inputs []InputDigestPair) string {
	cp := make([]InputDigestPair, len(inputs))
	copy(cp, inputs)
	sort.Slice(cp, func(i, j int) bool {
		if cp[i].ToInput != cp[j].ToInput {
			return cp[i].ToInput < cp[j].ToInput
		}
		return cp[i].ArtifactHash < cp[j].ArtifactHash
	})
	payload := struct {
		SpecHash string            `json:"spec_hash"`
		Inputs   []InputDigestPair `json:"inputs"`
	}{
		SpecHash: specHash,
		Inputs:   cp,
	}
	b, _ := CanonicalJSON(payload)
	return SHA256Hex(b)
}

// GlobScopesOverlap checks conservatively whether two sets of write_scope globs can match a common path.
func GlobScopesOverlap(a, b []string) (bool, string, string) {
	for _, pa := range a {
		for _, pb := range b {
			if globsMayOverlap(pa, pb) {
				return true, pa, pb
			}
		}
	}
	return false, "", ""
}

func cleanGlob(p string) string {
	p = strings.TrimSpace(strings.ReplaceAll(p, "\\", "/"))
	p = strings.TrimPrefix(p, "./")
	return p
}

// globsMayOverlap performs conservative path-segment overlap detection for ** and * globs.
func globsMayOverlap(a, b string) bool {
	a = cleanGlob(a)
	b = cleanGlob(b)
	if a == "" || b == "" {
		return false
	}
	if a == b || a == "**" || b == "**" || a == "**/*" || b == "**/*" {
		return true
	}
	// If either matches the other literally (e.g. "internal/auth/**" vs "internal/auth/jwt.go")
	if ok, _ := doublestar.Match(a, b); ok {
		return true
	}
	if ok, _ := doublestar.Match(b, a); ok {
		return true
	}

	segsA := strings.Split(a, "/")
	segsB := strings.Split(b, "/")
	return segsMayOverlap(segsA, segsB)
}

func segsMayOverlap(a, b []string) bool {
	memo := make(map[[2]int]bool)
	var dfs func(i, j int) bool
	dfs = func(i, j int) bool {
		key := [2]int{i, j}
		if v, ok := memo[key]; ok {
			return v
		}
		if i == len(a) && j == len(b) {
			return true
		}
		// Trailing ** can match zero or more segments
		if i < len(a) && a[i] == "**" {
			if dfs(i+1, j) || (j < len(b) && dfs(i, j+1)) {
				memo[key] = true
				return true
			}
			memo[key] = false
			return false
		}
		if j < len(b) && b[j] == "**" {
			if dfs(i, j+1) || (i < len(a) && dfs(i+1, j)) {
				memo[key] = true
				return true
			}
			memo[key] = false
			return false
		}
		if i == len(a) || j == len(b) {
			memo[key] = false
			return false
		}
		if segPatternOverlap(a[i], b[j]) && dfs(i+1, j+1) {
			memo[key] = true
			return true
		}
		memo[key] = false
		return false
	}
	return dfs(0, 0)
}

func segPatternOverlap(p1, p2 string) bool {
	if p1 == p2 || p1 == "*" || p2 == "*" {
		return true
	}
	if !hasWildcard(p1) && !hasWildcard(p2) {
		return p1 == p2
	}
	if !hasWildcard(p1) {
		ok, _ := path.Match(p2, p1)
		return ok
	}
	if !hasWildcard(p2) {
		ok, _ := path.Match(p1, p2)
		return ok
	}
	// Both have wildcards (e.g. "jwt*.go" vs "*_test.go"): check literal prefix/suffix compatibility
	pre1, suf1 := splitWildcardEnds(p1)
	pre2, suf2 := splitWildcardEnds(p2)
	minPre := min(len(pre1), len(pre2))
	if pre1[:minPre] != pre2[:minPre] {
		return false
	}
	minSuf := min(len(suf1), len(suf2))
	if suf1[len(suf1)-minSuf:] != suf2[len(suf2)-minSuf:] {
		return false
	}
	return true
}

func hasWildcard(s string) bool {
	return strings.ContainsAny(s, "*?[")
}

func splitWildcardEnds(s string) (prefix, suffix string) {
	first := strings.IndexAny(s, "*?[")
	if first == -1 {
		return s, s
	}
	last := strings.LastIndexAny(s, "*?]")
	if last == -1 {
		last = first
	}
	return s[:first], s[last+1:]
}

// MatchAnyGlob checks whether a file path matches at least one glob pattern.
func MatchAnyGlob(filePath string, patterns []string) bool {
	fp := cleanGlob(filePath)
	for _, pat := range patterns {
		cp := cleanGlob(pat)
		if ok, _ := doublestar.Match(cp, fp); ok {
			return true
		}
	}
	return false
}
