/*
Copyright 2025 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package logic

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/vterrors"
)

// ringMemberIDs returns the member ids "0" to "size-1".
func ringMemberIDs(size int) []string {
	ids := make([]string, size)
	for i := range ids {
		ids[i] = strconv.Itoa(i)
	}
	return ids
}

// ringViewOf returns the view of member idx of a ring of the given size.
func ringViewOf(idx, ringSize int) *ringView {
	id := strconv.Itoa(idx)
	return &ringView{self: id, peers: slices.DeleteFunc(ringMemberIDs(ringSize), func(peer string) bool { return peer == id })}
}

// isWatcher reports whether member idx of a ring of the given size watches the
// keyspace/shard.
func isWatcher(idx, ringSize int, keyspace, shard string, watchersPerShard int) bool {
	view := ringViewOf(idx, ringSize)
	return isRingWatcher(view.self, view.peers, keyspace, shard, watchersPerShard)
}

// watchersFor returns the set of ring members that watch the given
// keyspace/shard for a ring of ringSize with watchersPerShard watchers.
func watchersFor(keyspace, shard string, ringSize, watchersPerShard int) map[int]bool {
	watchers := make(map[int]bool)
	for idx := range ringSize {
		if isWatcher(idx, ringSize, keyspace, shard, watchersPerShard) {
			watchers[idx] = true
		}
	}
	return watchers
}

func TestRingWeight_Deterministic(t *testing.T) {
	want := ringWeight("3", "ks/0")
	for range 10 {
		assert.Equal(t, want, ringWeight("3", "ks/0"),
			"same (member, key) must produce the same weight")
	}
}

func TestRingWeight_VariesWithIndexAndKey(t *testing.T) {
	assert.NotEqual(t, ringWeight("0", "ks/0"), ringWeight("1", "ks/0"),
		"different members should (almost always) differ")
	assert.NotEqual(t, ringWeight("0", "ks/0"), ringWeight("0", "ks/1"),
		"different keys should (almost always) differ")
}

// TestRingWeight_Pinned pins ringWeight to fixed values. Instances that compute
// weights differently disagree about which shards they own, which silently
// leaves shards unwatched, so a change to the hash function or to the
// "<member>#<keyspace>/<shard>" key layout has to fail here. The expected values
// were computed with an independent xxhash64 implementation.
func TestRingWeight_Pinned(t *testing.T) {
	tests := []struct {
		ringIndex     int
		keyspaceShard string
		want          uint64
	}{
		{ringIndex: 0, keyspaceShard: "ks/0", want: 0x9f8745d34cb8ba3a},
		{ringIndex: 3, keyspaceShard: "ks/0", want: 0x1ce1f35fe4ad9f74},
		{ringIndex: 1, keyspaceShard: "commerce/-80", want: 0xeb003a2a6fdc957f},
		{ringIndex: 7, keyspaceShard: "customer/80-", want: 0x1547abe0f6f1a706},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, ringWeight(strconv.Itoa(tc.ringIndex), tc.keyspaceShard),
			"ringWeight(%d, %q)", tc.ringIndex, tc.keyspaceShard)
	}
}

func TestHigherRank(t *testing.T) {
	// Higher weight wins regardless of member id.
	assert.True(t, higherRank(10, "5", 9, "0"), "greater weight outranks")
	assert.False(t, higherRank(9, "0", 10, "5"), "lesser weight does not outrank")
	// Equal weights break toward the lower member id.
	assert.True(t, higherRank(7, "1", 7, "2"), "tie: lower id outranks higher id")
	assert.False(t, higherRank(7, "2", 7, "1"), "tie: higher id does not outrank lower id")
	assert.False(t, higherRank(7, "2", 7, "2"), "identical candidate does not outrank itself")
}

// TestIsRingWatcher_WatchesEverythingWithFewMembers verifies that when there
// are no more members than watchers, every member watches everything.
func TestIsRingWatcher_WatchesEverythingWithFewMembers(t *testing.T) {
	for _, watchersPerShard := range []int{1, 3} {
		for ringSize := 1; ringSize <= watchersPerShard; ringSize++ {
			for idx := 0; idx < ringSize; idx++ {
				assert.True(t, isWatcher(idx, ringSize, "ks", "0", watchersPerShard),
					"ringSize=%d watchers=%d idx=%d must watch everything", ringSize, watchersPerShard, idx)
			}
		}
	}
}

func TestIsRingWatcher_Deterministic(t *testing.T) {
	want := isWatcher(2, 8, "mykeyspace", "0", 3)
	for range 10 {
		assert.Equal(t, want, isWatcher(2, 8, "mykeyspace", "0", 3),
			"repeated calls must return the same result")
	}
}

// TestIsRingWatcher_ExactlyKWatchersPerShard verifies that once the ring is
// larger than the watcher count, every shard is watched by exactly
// watchersPerShard instances.
func TestIsRingWatcher_ExactlyKWatchersPerShard(t *testing.T) {
	for _, watchersPerShard := range []int{1, 2, 3, 4} {
		for _, ringSize := range []int{watchersPerShard + 1, 8, 12} {
			for i := range 100 {
				ks := fmt.Sprintf("keyspace%d", i)
				watchers := watchersFor(ks, "0", ringSize, watchersPerShard)
				assert.Len(t, watchers, watchersPerShard,
					"ringSize=%d watchers=%d: shard %s/0 must have exactly %d watchers",
					ringSize, watchersPerShard, ks, watchersPerShard)
			}
		}
	}
}

// TestIsRingWatcher_PinnedWatcherSets pins the watcher set of a few shards.
// The sets are what every instance of a rolling upgrade must agree on, so they
// must not change from one release to the next. The expected values were
// computed with an independent xxhash64 implementation.
func TestIsRingWatcher_PinnedWatcherSets(t *testing.T) {
	tests := []struct {
		keyspace         string
		shard            string
		ringSize         int
		watchersPerShard int
		want             []int
	}{
		{keyspace: "ks", shard: "0", ringSize: 8, watchersPerShard: 3, want: []int{4, 5, 6}},
		{keyspace: "commerce", shard: "-80", ringSize: 8, watchersPerShard: 3, want: []int{0, 1, 4}},
		{keyspace: "commerce", shard: "80-", ringSize: 8, watchersPerShard: 3, want: []int{0, 5, 6}},
		{keyspace: "customer", shard: "0", ringSize: 8, watchersPerShard: 3, want: []int{0, 2, 3}},
		{keyspace: "ks", shard: "0", ringSize: 5, watchersPerShard: 2, want: []int{0, 4}},
		{keyspace: "commerce", shard: "-80", ringSize: 5, watchersPerShard: 2, want: []int{1, 4}},
		{keyspace: "ks", shard: "0", ringSize: 12, watchersPerShard: 1, want: []int{5}},
		{keyspace: "commerce", shard: "-80", ringSize: 12, watchersPerShard: 1, want: []int{1}},
	}
	for _, tc := range tests {
		got := slices.Sorted(maps.Keys(watchersFor(tc.keyspace, tc.shard, tc.ringSize, tc.watchersPerShard)))
		assert.Equal(t, tc.want, got, "watchers of %s/%s with ringSize=%d watchersPerShard=%d",
			tc.keyspace, tc.shard, tc.ringSize, tc.watchersPerShard)
	}
}

// TestIsRingWatcher_NoShardOrphaned verifies every shard keeps at least one
// watcher across a range of ring sizes.
func TestIsRingWatcher_NoShardOrphaned(t *testing.T) {
	const watchersPerShard = 3
	for _, ringSize := range []int{1, 4, 5, 10, 25} {
		for i := range 200 {
			ks := fmt.Sprintf("keyspace%d", i)
			assert.NotEmpty(t, watchersFor(ks, "0", ringSize, watchersPerShard),
				"ringSize=%d: shard %s/0 must have at least one watcher", ringSize, ks)
		}
	}
}

// TestIsRingWatcher_ResizePreservesCoverage is the core property: a resize of
// m instances keeps at least max(0, watchersPerShard-m) of a shard's watchers.
// For m=1 that is watchersPerShard-1. This is what rendezvous hashing buys over
// modulo, where nearly every shard would remap at once. It also documents the
// limit: once m >= watchersPerShard the old and new watcher sets can be
// disjoint.
//
// This bounds the overlap of the two watcher sets, not live coverage. Whether
// a shard stays watched while members join also depends on a joining member
// only being counted by the others once it is watching; see ringMembership.
func TestIsRingWatcher_ResizePreservesCoverage(t *testing.T) {
	const (
		watchersPerShard = 3
		maxRingSize      = 40
		numKeyspaces     = 200
	)
	keyspaces := make([]string, numKeyspaces)
	for i := range keyspaces {
		keyspaces[i] = fmt.Sprintf("keyspace%d", i)
	}
	// A shard's watcher set depends only on the ring size, so compute each size's
	// sets once instead of once per (before, after) pair.
	watchers := make([][]map[int]bool, maxRingSize)
	for ringSize := watchersPerShard; ringSize < maxRingSize; ringSize++ {
		watchers[ringSize] = make([]map[int]bool, numKeyspaces)
		for i, ks := range keyspaces {
			watchers[ringSize][i] = watchersFor(ks, "0", ringSize, watchersPerShard)
		}
	}

	for before := watchersPerShard; before < maxRingSize; before++ {
		for after := watchersPerShard; after < maxRingSize; after++ {
			m := after - before
			if m < 0 {
				m = -m
			}
			wantShared := max(0, watchersPerShard-m)
			for i, ks := range keyspaces {
				beforeSet := watchers[before][i]
				afterSet := watchers[after][i]

				shared := 0
				for idx := range beforeSet {
					if afterSet[idx] {
						shared++
					}
				}
				assert.GreaterOrEqual(t, shared, wantShared,
					"resize %d->%d (m=%d) for %s/0 must retain >= %d watchers (before=%v after=%v)",
					before, after, m, ks, wantShared, beforeSet, afterSet)
			}
		}
	}
}

// TestIsRingWatcher_ReasonableDistribution verifies load is spread across
// instances without any instance carrying far more than its share.
func TestIsRingWatcher_ReasonableDistribution(t *testing.T) {
	const (
		ringSize         = 8
		watchersPerShard = 3
		numKeyspaces     = 1000
	)
	counts := make([]int, ringSize)
	for i := range numKeyspaces {
		ks := fmt.Sprintf("keyspace%d", i)
		for idx := range watchersFor(ks, "0", ringSize, watchersPerShard) {
			counts[idx]++
		}
	}
	// Each instance watches ~watchersPerShard/ringSize of the fleet.
	expected := numKeyspaces * watchersPerShard / ringSize
	for idx, count := range counts {
		assert.InDelta(t, expected, count, float64(expected)*0.3,
			"instance %d watches %d shards; expected ~%d +/-30%%", idx, count, expected)
	}
}

func TestValidateRingConfig(t *testing.T) {
	assert.NoError(t, validateRingConfig(0), "0 disables the ring")
	assert.NoError(t, validateRingConfig(3))
	err := validateRingConfig(-1)
	require.ErrorContains(t, err, "--vtorc-ring-watchers-per-shard must be >= 0")
	assert.Equal(t, vtrpcpb.Code_INVALID_ARGUMENT, vterrors.Code(err))
}

// TestIsRingWatcher_PeerOrderDoesNotMatter verifies that the members can be
// listed in any order, which the topology server does not guarantee.
func TestIsRingWatcher_PeerOrderDoesNotMatter(t *testing.T) {
	peers := ringMemberIDs(9)[1:]
	reversed := slices.Clone(peers)
	slices.Reverse(reversed)
	for i := range 100 {
		ks := fmt.Sprintf("keyspace%d", i)
		assert.Equal(t, isRingWatcher("0", peers, ks, "0", 3), isRingWatcher("0", reversed, ks, "0", 3), ks)
	}
}
