/*
Copyright 2026 The Vitess Authors.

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
	"context"
	"fmt"
	"log/slog"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"

	"vitess.io/vitess/go/stats"
	"vitess.io/vitess/go/vt/log"
	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/vterrors"
	"vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/process"
)

const (
	// ringMembersPath is the global topology directory in which VTOrc
	// instances register themselves, one file per instance.
	ringMembersPath = "vtorc/members"
	// ringTTLBeats is how many heartbeat intervals a member may go without
	// changing its registration before the other members consider it gone.
	ringTTLBeats = 3
	// ringLeaveTimeout is how long leaving the ring waits for the heartbeat to
	// stop, and then how long it waits to remove the registration.
	ringLeaveTimeout = 2 * time.Second
)

var (
	// ringWatchersPerShard is the number of VTOrc instances that watch each
	// shard. 0 (the default) disables the ring, and the instance watches every
	// shard that --clusters-to-watch selects.
	ringWatchersPerShard int

	// ringMembers is this instance's registration in the ring. It is nil when
	// the ring is disabled.
	ringMembers *ringMembership

	// ringCurrentView is the ring membership that shard ownership is ranked
	// against. It is nil, meaning that every shard is watched, until this
	// instance knows the ring members and finds itself among them.
	ringCurrentView atomic.Pointer[ringView]
)

func init() {
	stats.NewGaugeFunc("VtorcRingWatchersPerShard", "Number of VTOrc instances that watch each shard under the consistent hash ring (0 = disabled)", func() int64 {
		return int64(ringWatchersPerShard)
	})
	stats.NewGaugeFunc("VtorcRingMembers", "Number of VTOrc instances, including this one, that this instance ranks shards against (0 = every shard is watched)", func() int64 {
		view := ringCurrentView.Load()
		if view == nil {
			return 0
		}
		return int64(len(view.peers) + 1)
	})
}

// ringView is an immutable snapshot of the ring: this instance and the other
// members that are counted when ranking a shard's watchers.
type ringView struct {
	self  string
	peers []string
}

// shouldWatchInRing reports whether this instance is one of the ring's
// watchers of the shard. It is true when the ring is disabled and while the
// ring membership is unknown, so that the instance watches too much rather than
// too little.
func shouldWatchInRing(keyspace, shard string) bool {
	view := ringCurrentView.Load()
	if view == nil {
		return true
	}
	return isRingWatcher(view.self, view.peers, keyspace, shard, ringWatchersPerShard)
}

// validateRingConfig checks the --vtorc-ring-watchers-per-shard flag value. It
// is separated from OpenTabletDiscovery so it can be unit-tested without
// starting discovery.
func validateRingConfig(watchersPerShard int) error {
	if watchersPerShard < 0 {
		return vterrors.Errorf(vtrpcpb.Code_INVALID_ARGUMENT, "--vtorc-ring-watchers-per-shard must be >= 0, got %d", watchersPerShard)
	}
	return nil
}

// ringMembership registers this VTOrc instance in the global topology and
// tracks which other instances are registered and alive.
//
// Each instance rewrites its registration file every heartbeat interval.
// Whether another member is alive is decided by this instance alone, by whether
// the file's content changed within the TTL on this instance's own clock. No
// clocks are compared between hosts. A member that this instance has not
// observed for a full TTL is not counted when ranking, so that a joining member
// is already watching its shards before the members it displaces stop watching
// them.
type ringMembership struct {
	conn topo.Conn
	// dir is the topology directory shared by the instances that rank shards
	// against each other.
	dir  string
	self string
	// heartbeat is how often the registration is rewritten, and ttl how long a
	// member may go unchanged before it is considered gone.
	heartbeat time.Duration
	ttl       time.Duration
	// ready reports whether this instance is watching the shards that it ranks
	// itself first for. It only registers once it is, because the others stop
	// watching those shards as soon as they count it.
	ready func() bool

	// seen, lastRead and view are only accessed by refresh, which runs from
	// the discovery loop.
	seen     map[string]*ringObservation
	lastRead time.Time
	view     *ringView

	stop context.CancelFunc
	done chan struct{}
	// left is set once this instance has left the ring.
	left atomic.Bool
}

// ringObservation is what this instance has seen of one member's registration.
// changed is whether the content was seen to change after it was first seen.
type ringObservation struct {
	content    string
	firstSeen  time.Time
	lastChange time.Time
	changed    bool
}

// newRingMembership returns a ring membership for the instance self.
// Instances only rank shards against each other when they watch the same
// --clusters-to-watch, so those select the topology directory.
func newRingMembership(conn topo.Conn, self string, clusters []string, heartbeat time.Duration) *ringMembership {
	group := strconv.FormatUint(xxhash.Sum64String(strings.Join(slices.Sorted(slices.Values(clusters)), ",")), 16)
	return &ringMembership{
		conn:      conn,
		dir:       path.Join(ringMembersPath, group),
		self:      self,
		heartbeat: heartbeat,
		ttl:       ringTTLBeats * heartbeat,
		ready:     process.FirstDiscoveryCycleComplete.Load,
		seen:      make(map[string]*ringObservation),
	}
}

// ringMemberID returns the id of the ring member that runs on host and listens
// on port. The id is the name of the member's registration in the topology
// server.
func ringMemberID(host string, port int) string {
	return fmt.Sprintf("%s-%d", host, port)
}

// startRingMembership registers this instance in the ring and starts its
// heartbeat, unless the ring is disabled.
func startRingMembership() error {
	if ringWatchersPerShard <= 0 {
		return nil
	}
	host, err := os.Hostname()
	if err != nil {
		return err
	}
	conn, err := ts.ConnForCell(context.Background(), topo.GlobalCell)
	if err != nil {
		return err
	}
	ringMembers = newRingMembership(conn, ringMemberID(host, servenv.Port()), clustersToWatch, config.GetTopoInformationRefreshDuration())
	ringMembers.start()
	return nil
}

// start begins rewriting this instance's registration every heartbeat interval
// while it is ready.
func (m *ringMembership) start() {
	ctx, cancel := context.WithCancel(context.Background())
	m.stop = cancel
	m.done = make(chan struct{})
	go func() {
		defer close(m.done)
		ticker := time.NewTicker(m.heartbeat)
		defer ticker.Stop()
		for beat := 1; ; {
			if m.ready() {
				beatCtx, beatCancel := context.WithTimeout(ctx, m.heartbeat)
				_, err := m.conn.Update(beatCtx, path.Join(m.dir, m.self), fmt.Appendf(nil, `{"beat":%d}`, beat), nil)
				beatCancel()
				if err != nil && ctx.Err() == nil {
					log.Warn("Failed to register in the VTOrc ring", slog.Any("error", err))
				}
				beat++
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// leave stops the heartbeat and removes this instance's registration, so that
// the other members take over its shards at their next refresh instead of
// waiting for the TTL. It takes at most twice ringLeaveTimeout, to leave the
// time that shutting down allows for the recoveries that are still running. The
// instance keeps the view that it left with, because it is still watching the
// shards of its recoveries and would otherwise watch every shard.
func (m *ringMembership) leave() {
	m.left.Store(true)
	m.stop()
	select {
	case <-m.done:
	case <-time.After(ringLeaveTimeout):
	}
	ctx, cancel := context.WithTimeout(context.Background(), ringLeaveTimeout)
	defer cancel()
	if err := m.conn.Delete(ctx, path.Join(m.dir, m.self), nil); err != nil && !topo.IsErrType(err, topo.NoNode) {
		log.Warn("Failed to remove the VTOrc ring registration", slog.Any("error", err))
	}
}

// refresh reads the ring members and publishes the view that shard ownership
// is ranked against. Reading takes a call per member, so it is limited to a
// third of the heartbeat to leave the rest of the refresh pass, which has a
// heartbeat to complete, to the shard and tablet refreshes.
func (m *ringMembership) refresh(ctx context.Context) {
	if m.left.Load() {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, m.heartbeat/3)
	defer cancel()
	view := m.observe(readCtx, time.Now())
	if m.left.Load() {
		// leave removes the registration, so a read that was already under way
		// can come back without it.
		return
	}
	if !view.equal(m.view) {
		if view == nil {
			log.Info("VTOrc ring members unknown, watching every shard")
		} else {
			log.Info("VTOrc ring members changed", slog.Any("peers", view.peers))
		}
	}
	m.view = view
	ringCurrentView.Store(view)
}

// equal reports whether two views rank shards against the same members.
func (v *ringView) equal(other *ringView) bool {
	if v == nil || other == nil {
		return v == other
	}
	return slices.Equal(v.peers, other.peers)
}

// observe reads the registrations and returns the view of the ring at now. It
// returns nil, meaning that every shard is watched, when the registrations have
// not been read for a full TTL or this instance's own registration is missing.
// A failed read keeps the previous view until then.
func (m *ringMembership) observe(ctx context.Context, now time.Time) *ringView {
	if err := m.read(ctx, now); err != nil {
		log.Warn("Failed to read the VTOrc ring members", slog.Any("error", err))
		if now.Sub(m.lastRead) < m.ttl {
			return m.view
		}
		return nil
	}
	m.lastRead = now

	if m.seen[m.self] == nil {
		return nil
	}
	view := &ringView{self: m.self}
	for id, observation := range m.seen {
		// A member only counts once it has been seen for a full TTL and its
		// registration has been seen to change, which a registration that a
		// stopped instance left behind never does.
		if id != m.self && observation.changed && now.Sub(observation.firstSeen) >= m.ttl {
			view.peers = append(view.peers, id)
		}
	}
	slices.Sort(view.peers)
	return view
}

// read updates what this instance has seen of the registrations. It removes
// the registrations that have not changed within the TTL, which belong to
// instances that are gone.
func (m *ringMembership) read(ctx context.Context, now time.Time) error {
	entries, err := m.conn.ListDir(ctx, m.dir, false /* full */)
	if err != nil && !topo.IsErrType(err, topo.NoNode) {
		return err
	}
	if len(m.seen) > 0 && now.Sub(m.lastRead) >= m.ttl {
		// Registrations that did not change while they could not be read say
		// nothing about whether their instances are running, so they start
		// over.
		log.Warn("The VTOrc ring was not read for a TTL, so its members start over", slog.Duration("since", now.Sub(m.lastRead)))
		for _, observation := range m.seen {
			observation.lastChange = now
		}
	}
	seen := make(map[string]*ringObservation, len(entries))
	for _, entry := range entries {
		filePath := path.Join(m.dir, entry.Name)
		content, version, err := m.conn.Get(ctx, filePath)
		if topo.IsErrType(err, topo.NoNode) {
			continue
		}
		if err != nil {
			// One registration that cannot be read must not keep every
			// instance from reading the ring. Its member stays as it was last
			// seen until that is a TTL ago.
			log.Warn("Failed to read a VTOrc ring member", slog.String("member", entry.Name), slog.Any("error", err))
			if previous := m.seen[entry.Name]; previous != nil && now.Sub(previous.lastChange) < m.ttl {
				seen[entry.Name] = previous
			}
			continue
		}
		observation := m.seen[entry.Name]
		switch {
		case observation == nil:
			observation = &ringObservation{content: string(content), firstSeen: now, lastChange: now}
		case observation.content != string(content):
			observation.content, observation.lastChange, observation.changed = string(content), now, true
		}
		if now.Sub(observation.lastChange) >= m.ttl {
			// Deleting at the version that was read leaves a registration
			// that changed in the meantime alone.
			_ = m.conn.Delete(ctx, filePath, version)
			continue
		}
		seen[entry.Name] = observation
	}
	if err := ctx.Err(); err != nil {
		// The registrations that were not reached in time say nothing about their
		// members, and counting them as unreadable would let them lapse one by
		// one.
		return err
	}
	m.seen = seen
	return nil
}
