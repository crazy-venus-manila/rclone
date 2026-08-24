package bisync

import (
	"context"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/sync/trackrenames"
)

func (b *bisyncRun) trackedRenameExemptions(ctx context.Context, ds1, ds2 *deltaSet) (path1, path2 int, err error) {
	strategy, err := trackrenames.ParseStrategy(fs.GetConfig(ctx).TrackRenamesStrategy)
	if err != nil {
		return 0, 0, err
	}
	if ds1.exceedsDeletes(0) {
		path1 = b.trackedRenameExemptionsForPath(ctx, ds1, ds2, strategy, true)
	}
	if ds2.exceedsDeletes(0) {
		path2 = b.trackedRenameExemptionsForPath(ctx, ds2, ds1, strategy, false)
	}
	return path1, path2, nil
}

func (b *bisyncRun) trackedRenameExemptionsForPath(ctx context.Context, changed, other *deltaSet, strategy trackrenames.Strategy, path1 bool) int {
	fsrc, fdst := b.fs1, b.fs2
	srcListing, dstListing := b.march.ls1, b.march.ls2
	srcObjects, dstObjects := b.march.objects1, b.march.objects2
	if !path1 {
		fsrc, fdst = b.fs2, b.fs1
		srcListing, dstListing = b.march.ls2, b.march.ls1
		srcObjects, dstObjects = b.march.objects2, b.march.objects1
	}

	if !operations.CanServerSideMove(fdst) {
		fs.Infof(fdst, "Not checking tracked renames for --max-delete because the destination does not support server-side move or copy")
		return 0
	}
	commonHash := fsrc.Hashes().Overlap(fdst.Hashes()).GetOne()
	if strategy.UsesHash() && commonHash == hash.None {
		fs.Infof(fdst, "Not checking tracked renames for --max-delete because the source and destination do not have a common hash")
		return 0
	}
	modifyWindow := fs.GetModifyWindow(ctx, fsrc, fdst)
	if strategy.UsesModtime() && modifyWindow == fs.ModTimeNotSupported {
		fs.Infof(fdst, "Not checking tracked renames for --max-delete because either the source or destination does not support modtime")
		return 0
	}

	sources := make([]fs.Object, 0)
	possibleSizes := make(map[int64]struct{})
	for _, name := range changed.sort() {
		if changed.deltas[name] != deltaNew || b.aliases.Alias(name) != name {
			continue
		}
		if _, found := other.deltas[name]; found || dstListing.has(name) {
			continue
		}
		if obj := srcObjects[name]; obj != nil {
			sources = append(sources, obj)
			possibleSizes[obj.Size()] = struct{}{}
		}
	}
	if len(sources) == 0 {
		return 0
	}

	matcher := trackrenames.NewMatcher(ctx, strategy, commonHash, modifyWindow)
	for _, name := range changed.sort() {
		if changed.deltas[name] != deltaDeleted || b.aliases.Alias(name) != name {
			continue
		}
		if _, found := other.deltas[name]; found || srcListing.has(name) || !dstListing.has(name) {
			continue
		}
		if obj := dstObjects[name]; obj != nil {
			if _, possible := possibleSizes[obj.Size()]; possible {
				matcher.Add(obj)
			}
		}
	}
	return matcher.CountGuaranteedMatches(sources)
}
