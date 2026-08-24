// Package trackrenames matches source and destination objects for server-side renames.
package trackrenames

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
)

// Strategy identifies the object attributes used to match renames.
type Strategy byte

const (
	// StrategyHash includes the configured hash in the rename identifier.
	StrategyHash Strategy = 1 << iota
	// StrategyModtime requires matching modification times within the modify window.
	StrategyModtime
	// StrategyLeaf includes the leaf name in the rename identifier.
	StrategyLeaf
)

// UsesHash reports whether the strategy compares hashes.
func (strategy Strategy) UsesHash() bool {
	return strategy&StrategyHash != 0
}

// UsesModtime reports whether the strategy compares modification times.
func (strategy Strategy) UsesModtime() bool {
	return strategy&StrategyModtime != 0
}

// UsesLeaf reports whether the strategy compares leaf names.
func (strategy Strategy) UsesLeaf() bool {
	return strategy&StrategyLeaf != 0
}

// ParseStrategy parses a comma-separated track-renames strategy.
func ParseStrategy(strategies string) (strategy Strategy, err error) {
	if strategies == "" {
		return 0, nil
	}
	for value := range strings.SplitSeq(strategies, ",") {
		switch value {
		case "hash":
			strategy |= StrategyHash
		case "modtime":
			strategy |= StrategyModtime
		case "leaf":
			strategy |= StrategyLeaf
		case "size":
			// Size is always part of the identifier.
		default:
			return strategy, fmt.Errorf("unknown track renames strategy %q", value)
		}
	}
	return strategy, nil
}

// Matcher stores destination objects and consumes them when a source object matches.
type Matcher struct {
	ctx          context.Context
	strategy     Strategy
	hashType     hash.Type
	modifyWindow time.Duration
	mu           sync.Mutex
	objects      map[string][]fs.Object
}

// NewMatcher constructs an empty rename matcher.
func NewMatcher(ctx context.Context, strategy Strategy, hashType hash.Type, modifyWindow time.Duration) *Matcher {
	return &Matcher{
		ctx:          ctx,
		strategy:     strategy,
		hashType:     hashType,
		modifyWindow: modifyWindow,
		objects:      make(map[string][]fs.Object),
	}
}

// Add stores a destination object and reports whether it produced a usable identifier.
func (m *Matcher) Add(obj fs.Object) bool {
	id := m.renameID(obj)
	if id == "" {
		return false
	}
	m.mu.Lock()
	m.objects[id] = append(m.objects[id], obj)
	m.mu.Unlock()
	return true
}

// Match consumes and returns the first destination object matching src.
func (m *Matcher) Match(src fs.Object) (dst fs.Object) {
	id := m.renameID(src)
	if id == "" {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	dsts := m.objects[id]
	if len(dsts) == 0 {
		return nil
	}

	match := 0
	if m.strategy.UsesModtime() {
		match = -1
		srcModTime := src.ModTime(m.ctx)
		for i, candidate := range dsts {
			delta := candidate.ModTime(m.ctx).Sub(srcModTime)
			if delta < m.modifyWindow && delta > -m.modifyWindow {
				match = i
				break
			}
		}
		if match < 0 {
			return nil
		}
	}

	dst = dsts[match]
	dsts = slices.Delete(dsts, match, match+1)
	if len(dsts) == 0 {
		delete(m.objects, id)
	} else {
		m.objects[id] = dsts
	}
	return dst
}

// CountGuaranteedMatches returns a lower bound on matches independent of matching order.
// It does not consume the destination objects stored in the matcher.
func (m *Matcher) CountGuaranteedMatches(sources []fs.Object) int {
	sourceGroups := make(map[string][]fs.Object)
	for _, src := range sources {
		id := m.renameID(src)
		if id != "" {
			sourceGroups[id] = append(sourceGroups[id], src)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	matches := 0
	for id, srcs := range sourceGroups {
		dsts := m.objects[id]
		if len(dsts) == 0 {
			continue
		}
		if !m.strategy.UsesModtime() || m.allModtimesMatch(srcs, dsts) {
			matches += min(len(srcs), len(dsts))
		}
	}
	return matches
}

func (m *Matcher) allModtimesMatch(srcs, dsts []fs.Object) bool {
	minSrc, maxSrc := srcs[0].ModTime(m.ctx), srcs[0].ModTime(m.ctx)
	for _, src := range srcs[1:] {
		modTime := src.ModTime(m.ctx)
		if modTime.Before(minSrc) {
			minSrc = modTime
		}
		if modTime.After(maxSrc) {
			maxSrc = modTime
		}
	}
	minDst, maxDst := dsts[0].ModTime(m.ctx), dsts[0].ModTime(m.ctx)
	for _, dst := range dsts[1:] {
		modTime := dst.ModTime(m.ctx)
		if modTime.Before(minDst) {
			minDst = modTime
		}
		if modTime.After(maxDst) {
			maxDst = modTime
		}
	}
	return maxDst.Sub(minSrc) < m.modifyWindow && minDst.Sub(maxSrc) > -m.modifyWindow
}

func (m *Matcher) renameID(obj fs.Object) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "%d", obj.Size())

	if m.strategy.UsesHash() {
		sum, err := obj.Hash(m.ctx, m.hashType)
		if err != nil {
			fs.Debugf(obj, "Hash failed: %v", err)
			return ""
		}
		if sum == "" {
			return ""
		}
		builder.WriteRune(',')
		builder.WriteString(sum)
	}

	if m.strategy.UsesLeaf() {
		builder.WriteRune(',')
		builder.WriteString(path.Base(obj.Remote()))
	}

	return builder.String()
}
