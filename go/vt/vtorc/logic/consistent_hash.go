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
	"github.com/cespare/xxhash/v2"
)

// ringWeight returns the rendezvous-hashing (HRW) weight of a ring member for a
// keyspace/shard key. The weight depends only on the (member, key) pair and not
// on the rest of the ring, which is what keeps ownership stable as members join
// and leave: adding or removing a different member never changes this value.
//
// xxhash is used (rather than a weaker hash such as fnv) because HRW relies on
// the per-member weights for a given key being effectively independent; xxhash's
// avalanche gives that when only the member prefix changes. This mirrors the
// rendezvous hashing already used by vtgate's balancer (tabletWeight).
func ringWeight(member, keyspaceShard string) uint64 {
	h := xxhash.New()
	_, _ = h.WriteString(member)
	_, _ = h.WriteString("#")
	_, _ = h.WriteString(keyspaceShard)
	return h.Sum64()
}

// higherRank reports whether candidate a outranks candidate b under HRW: the
// higher weight wins, and equal weights (a vanishingly rare 64-bit collision)
// break toward the lower member id. The tie-break is deterministic so every
// VTOrc instance computes the same ordering and agrees on the watcher set.
func higherRank(weightA uint64, memberA string, weightB uint64, memberB string) bool {
	if weightA != weightB {
		return weightA > weightB
	}
	return memberA < memberB
}

// isRingWatcher reports whether self is one of the watchersPerShard
// highest-ranked members of the ring for the keyspace/shard under rendezvous
// hashing, i.e. whether self should watch that shard. peers are the other
// members of the ring.
//
// Because HRW weights are independent of the candidate set, a member joining or
// leaving moves a shard's top-k set by at most one member. When there are fewer
// than watchersPerShard members, every member is within the top-k and watches
// every shard.
func isRingWatcher(self string, peers []string, keyspace, shard string, watchersPerShard int) bool {
	key := keyspace + "/" + shard
	selfWeight := ringWeight(self, key)
	// self is a watcher iff fewer than watchersPerShard peers outrank it for this
	// key. Stop early once enough higher-ranked peers are found.
	higher := 0
	for _, peer := range peers {
		if higherRank(ringWeight(peer, key), peer, selfWeight, self) {
			higher++
			if higher >= watchersPerShard {
				return false
			}
		}
	}
	return true
}
