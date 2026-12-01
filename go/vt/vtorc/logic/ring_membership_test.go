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
	"errors"
	"expvar"
	"log/slog"
	"os"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/vt/log/logtest"
	"vitess.io/vitess/go/vt/servenv"
	"vitess.io/vitess/go/vt/topo"
	"vitess.io/vitess/go/vt/topo/memorytopo"
	"vitess.io/vitess/go/vt/vtorc/config"
	"vitess.io/vitess/go/vt/vtorc/process"
)

const testRingHeartbeat = time.Second

// advance moves the clock forward and waits for the heartbeats that are due by
// then to be written. It is only called inside a synctest bubble, where Sleep
// advances the fake clock and nothing waits in real time.
func advance(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// newTestRing starts the given members of one ring over a single topology
// server, and returns them along with the topology's fault injector.
func newTestRing(t *testing.T, ids ...string) (map[string]*ringMembership, *memorytopo.Factory) {
	t.Helper()
	ts, factory := memorytopo.NewServerAndFactory(t.Context())
	t.Cleanup(ts.Close)
	conn, err := ts.ConnForCell(t.Context(), topo.GlobalCell)
	require.NoError(t, err)
	members := make(map[string]*ringMembership, len(ids))
	for _, id := range ids {
		members[id] = newRingMembership(conn, id, nil, testRingHeartbeat)
		members[id].ready = func() bool { return true }
	}
	t.Cleanup(func() {
		for _, member := range members {
			if member.done != nil {
				member.stop()
				<-member.done
			}
		}
	})
	return members, factory
}

// observePeers returns the peers that the member counts after it observes the ring.
func observePeers(t *testing.T, member *ringMembership) []string {
	t.Helper()
	view := member.observe(t.Context(), time.Now())
	require.NotNil(t, view, "%s must know the ring", member.self)
	member.view = view
	return view.peers
}

// useRingGlobals replaces the globals that startRingMembership reads for the
// duration of a test, with a topology server of its own, and stops the heartbeat
// that it starts.
func useRingGlobals(t *testing.T, watchersPerShard int, clusters []string) {
	t.Helper()
	oldTs, oldClusters, oldWatchers, oldMembers := ts, clustersToWatch, ringWatchersPerShard, ringMembers
	wasComplete := process.FirstDiscoveryCycleComplete.Load()
	ts = memorytopo.NewServer(t.Context(), cell1)
	clustersToWatch, ringWatchersPerShard, ringMembers = clusters, watchersPerShard, nil
	process.FirstDiscoveryCycleComplete.Store(false)
	t.Cleanup(func() {
		if ringMembers != nil {
			ringMembers.stop()
			<-ringMembers.done
		}
		ts.Close()
		ts, clustersToWatch, ringWatchersPerShard, ringMembers = oldTs, oldClusters, oldWatchers, oldMembers
		process.FirstDiscoveryCycleComplete.Store(wasComplete)
	})
}

// TestStartRingMembership verifies that the ring membership that the instance
// starts is named after its host and port, ranks against the instances that
// watch the same clusters, and registers once the instance has completed its
// first discovery cycle and not before.
func TestStartRingMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useRingGlobals(t, 3, []string{"ks1", "ks2"})

		require.NoError(t, startRingMembership())
		member := ringMembers
		require.NotNil(t, member)
		host, err := os.Hostname()
		require.NoError(t, err)
		assert.Equal(t, ringMemberID(host, servenv.Port()), member.self)
		assert.Equal(t, newRingMembership(nil, "", []string{"ks2", "ks1"}, time.Second).dir, member.dir, "the clusters to watch select the ring")

		heartbeat := config.GetTopoInformationRefreshDuration()
		advance(2 * heartbeat)
		_, _, err = member.conn.Get(t.Context(), path.Join(member.dir, member.self))
		assert.True(t, topo.IsErrType(err, topo.NoNode), "no registration before the first discovery cycle completes, got %v", err)

		process.FirstDiscoveryCycleComplete.Store(true)
		advance(heartbeat)
		_, _, err = member.conn.Get(t.Context(), path.Join(member.dir, member.self))
		assert.NoError(t, err, "registered within a heartbeat of the first discovery cycle completing")
	})
}

// TestStartRingMembership_DisabledRingDoesNotRegister verifies that an instance
// that does not set --vtorc-ring-watchers-per-shard does not join the ring, so
// that the flag at its default changes nothing.
func TestStartRingMembership_DisabledRingDoesNotRegister(t *testing.T) {
	useRingGlobals(t, 0, nil)

	require.NoError(t, startRingMembership())
	assert.Nil(t, ringMembers)
}

// TestRingMembership_RegistersOnceReady verifies that a member does not
// register while it is not ready, because the others stop watching the shards
// that they rank it first for as soon as they count it, and registers within a
// heartbeat of becoming ready.
func TestRingMembership_RegistersOnceReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a")
		var ready atomic.Bool
		ring["a"].ready = ready.Load
		ring["a"].start()
		synctest.Wait()

		advance(2 * testRingHeartbeat)
		_, _, err := ring["a"].conn.Get(t.Context(), path.Join(ring["a"].dir, "a"))
		assert.True(t, topo.IsErrType(err, topo.NoNode), "a must not register before it is ready, got %v", err)

		ready.Store(true)
		advance(testRingHeartbeat)
		_, _, err = ring["a"].conn.Get(t.Context(), path.Join(ring["a"].dir, "a"))
		assert.NoError(t, err, "a must register within a heartbeat of becoming ready")
	})
}

// stuckUpdateConn is a topology connection whose writes only end with their
// context, and that counts the writes that it was asked for.
type stuckUpdateConn struct {
	topo.Conn
	started atomic.Int32
}

func (c *stuckUpdateConn) Update(ctx context.Context, _ string, _ []byte, _ topo.Version) (topo.Version, error) {
	c.started.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRingMembership_HeartbeatWriteIsBounded verifies that a write of the
// registration that does not return cannot hold up the writes after it for longer
// than a heartbeat, so that a topology server that hangs does not make the member
// lapse once it recovers.
func TestRingMembership_HeartbeatWriteIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a")
		conn := &stuckUpdateConn{Conn: ring["a"].conn}
		member := newRingMembership(conn, "a", nil, testRingHeartbeat)
		member.ready = func() bool { return true }
		member.start()
		t.Cleanup(func() {
			member.stop()
			<-member.done
		})

		advance(3 * testRingHeartbeat)
		assert.GreaterOrEqual(t, conn.started.Load(), int32(3), "every heartbeat starts a write")
		assert.Contains(t, logs.String(), "Failed to register in the VTOrc ring")
	})
}

// stalledListConn is a topology connection whose directory listings block until
// their context ends.
type stalledListConn struct {
	topo.Conn
}

func (stalledListConn) ListDir(ctx context.Context, _ string, _ bool) ([]topo.DirEntry, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRingMembership_RefreshReadIsBounded verifies that reading the ring cannot
// spend the time that the refresh pass leaves for the shard and tablet
// refreshes that follow it.
func TestRingMembership_RefreshReadIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a")
		member := newRingMembership(stalledListConn{ring["a"].conn}, "a", nil, testRingHeartbeat)
		t.Cleanup(func() { ringCurrentView.Store(nil) })

		ctx, cancel := context.WithTimeout(t.Context(), testRingHeartbeat)
		defer cancel()
		start := time.Now()
		member.refresh(ctx)
		assert.Equal(t, testRingHeartbeat/3, time.Since(start), "the read must end after a third of the heartbeat, not when the whole pass ends")
		assert.Contains(t, logs.String(), "Failed to read the VTOrc ring members")
	})
}

// TestRingMembership_JoiningMemberIsCountedOnceWarm verifies that a member that
// joins is only counted by the others after they have seen it for a full TTL,
// while it counts itself right away. The other members keep watching the shards
// that it takes over until then.
func TestRingMembership_JoiningMemberIsCountedOnceWarm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a", "b", "c")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()

		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		assert.Equal(t, []string{"b"}, observePeers(t, ring["a"]), "a counts b after seeing it for a full TTL")

		ring["c"].start()
		synctest.Wait()
		assert.Empty(t, observePeers(t, ring["c"]), "c has not seen a and b for a TTL yet, so it ranks itself alone")
		assert.Equal(t, []string{"b"}, observePeers(t, ring["a"]), "a does not count c yet")

		advance(2 * testRingHeartbeat)
		assert.Equal(t, []string{"b"}, observePeers(t, ring["a"]), "a does not count c before a full TTL")
		assert.Empty(t, observePeers(t, ring["c"]), "c still has not seen a and b for a full TTL")
		advance(testRingHeartbeat)
		assert.Equal(t, []string{"b", "c"}, observePeers(t, ring["a"]), "a counts c after a full TTL")
		assert.Equal(t, []string{"a", "b"}, observePeers(t, ring["c"]), "c counts a and b after a full TTL")
	})
}

// TestRingMembership_MemberThatStopsIsDroppedAfterTTL verifies that the other
// members stop counting a member that stops without leaving once its
// registration has not changed for a TTL, and remove its registration.
func TestRingMembership_MemberThatStopsIsDroppedAfterTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a", "b")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b"}, observePeers(t, ring["a"]))

		ring["b"].stop()
		<-ring["b"].done
		for range ringTTLBeats - 1 {
			advance(testRingHeartbeat)
			assert.Equal(t, []string{"b"}, observePeers(t, ring["a"]), "b is still counted within the TTL")
		}
		advance(testRingHeartbeat)
		assert.Empty(t, observePeers(t, ring["a"]), "b is not counted after its registration stopped changing for a TTL")

		_, _, err := ring["a"].conn.Get(t.Context(), path.Join(ring["a"].dir, "b"))
		assert.True(t, topo.IsErrType(err, topo.NoNode), "the registration of b must be removed, got %v", err)
	})
}

// TestRingMembership_LeavingMemberIsDroppedAtOnce verifies that a member that
// leaves is not counted by the others at their next observation, without waiting
// for its registration to expire.
func TestRingMembership_LeavingMemberIsDroppedAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a", "b")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b"}, observePeers(t, ring["a"]))

		ring["b"].leave()
		assert.Empty(t, observePeers(t, ring["a"]))
	})
}

// TestRingMembership_LeftMemberKeepsItsView verifies that a member that left
// the ring does not start watching every shard because its own registration is
// gone, as it is still finishing the recoveries that it started.
func TestRingMembership_LeftMemberKeepsItsView(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a", "b")
		t.Cleanup(func() { ringCurrentView.Store(nil) })
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			ring["a"].refresh(t.Context())
			advance(testRingHeartbeat)
		}
		ring["a"].refresh(t.Context())
		before := ringCurrentView.Load()
		require.NotNil(t, before)
		require.Equal(t, []string{"b"}, before.peers)

		ring["a"].leave()
		ring["a"].refresh(t.Context())
		assert.Same(t, before, ringCurrentView.Load(), "a keeps the view that it left with")
	})
}

// gatedListConn is a topology connection whose directory listings, once
// blocking is set, report that they started and then wait for release.
type gatedListConn struct {
	topo.Conn
	blocking atomic.Bool
	started  chan struct{}
	release  chan struct{}
}

func (c *gatedListConn) ListDir(ctx context.Context, dirPath string, full bool) ([]topo.DirEntry, error) {
	if c.blocking.Load() {
		c.started <- struct{}{}
		<-c.release
	}
	return c.Conn.ListDir(ctx, dirPath, full)
}

// TestRingMembership_LeaveDuringRefreshKeepsTheView verifies that a member that
// leaves while a refresh is reading the ring keeps its view. That refresh lists
// the ring after the registration of the member was removed, and would take it
// for a lapsed registration and watch every shard.
func TestRingMembership_LeaveDuringRefreshKeepsTheView(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a", "b")
		t.Cleanup(func() { ringCurrentView.Store(nil) })
		gate := &gatedListConn{Conn: ring["a"].conn, started: make(chan struct{}), release: make(chan struct{})}
		ring["a"].conn = gate
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			ring["a"].refresh(t.Context())
			advance(testRingHeartbeat)
		}
		ring["a"].refresh(t.Context())
		before := ringCurrentView.Load()
		require.NotNil(t, before)
		require.Equal(t, []string{"b"}, before.peers)

		gate.blocking.Store(true)
		refreshed := make(chan struct{})
		go func() {
			defer close(refreshed)
			ring["a"].refresh(t.Context())
		}()
		<-gate.started
		ring["a"].leave()
		close(gate.release)
		<-refreshed
		assert.Same(t, before, ringCurrentView.Load(), "a keeps the view that it left with")
	})
}

// TestRingMembership_ViewChangeIsLoggedOnce verifies that a change of the ring
// members is logged once, and not on every refresh, which includes that the
// members are listed in the same order every time that they are read.
func TestRingMembership_ViewChangeIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelInfo)
		ring, _ := newTestRing(t, "a", "b", "c", "d", "e")
		t.Cleanup(func() { ringCurrentView.Store(nil) })
		for _, member := range ring {
			member.start()
		}
		synctest.Wait()
		for range 8 {
			ring["a"].refresh(t.Context())
			advance(testRingHeartbeat)
		}
		assert.Equal(t, 2, strings.Count(logs.String(), "VTOrc ring members changed"), "once when a registers alone, and once when the others are counted")
	})
}

// TestRingMembersGauge verifies that VtorcRingMembers is the number of instances
// that this instance ranks shards against, itself included, and 0 while it
// watches every shard.
func TestRingMembersGauge(t *testing.T) {
	t.Cleanup(func() { ringCurrentView.Store(nil) })
	gauge := expvar.Get("VtorcRingMembers")
	require.NotNil(t, gauge)

	ringCurrentView.Store(nil)
	assert.Equal(t, "0", gauge.String(), "every shard is watched")
	ringCurrentView.Store(&ringView{self: "a"})
	assert.Equal(t, "1", gauge.String(), "this instance alone")
	ringCurrentView.Store(&ringView{self: "a", peers: []string{"b", "c"}})
	assert.Equal(t, "3", gauge.String(), "this instance and two peers")
}

// unresponsiveConn is a topology connection whose writes do not return until
// release is closed, and whose deletions only end with their context.
type unresponsiveConn struct {
	topo.Conn
	release chan struct{}
}

func (c unresponsiveConn) Update(context.Context, string, []byte, topo.Version) (topo.Version, error) {
	<-c.release
	return nil, errors.New("released")
}

func (c unresponsiveConn) Delete(ctx context.Context, _ string, _ topo.Version) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestRingMembership_LeaveIsBounded verifies that leaving the ring ends after
// the time that it allows for stopping the heartbeat and for removing the
// registration, however the topology server responds, so that it leaves the
// rest of the shutdown time for the recoveries that are still running.
func TestRingMembership_LeaveIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a")
		release := make(chan struct{})
		member := newRingMembership(unresponsiveConn{ring["a"].conn, release}, "a", nil, testRingHeartbeat)
		member.ready = func() bool { return true }
		member.start()
		t.Cleanup(member.stop)
		synctest.Wait()

		start := time.Now()
		member.leave()
		assert.Equal(t, 2*ringLeaveTimeout, time.Since(start))

		close(release)
		select {
		case <-member.done:
		case <-time.After(testRingHeartbeat):
			assert.Fail(t, "leaving must have stopped the heartbeat")
		}
		assert.Contains(t, logs.String(), "Failed to remove the VTOrc ring registration")
	})
}

// TestRingMembership_UnregisteredMemberWatchesEverything verifies that a member
// whose own registration is missing watches every shard, rather than ranking
// itself against members that do not count it.
func TestRingMembership_UnregisteredMemberWatchesEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a", "b")
		ring["b"].start()
		synctest.Wait()

		assert.Nil(t, ring["a"].observe(t.Context(), time.Now()), "a has not registered")

		ring["a"].start()
		synctest.Wait()
		assert.NotNil(t, ring["a"].observe(t.Context(), time.Now()), "a has registered")

		ring["a"].stop()
		<-ring["a"].done
		var view *ringView
		for range ringTTLBeats {
			advance(testRingHeartbeat)
			view = ring["a"].observe(t.Context(), time.Now())
		}
		assert.Nil(t, view, "the registration of a has lapsed")
	})
}

// TestRingMembership_UnreadableRingKeepsViewForOneTTL verifies that a member
// keeps ranking against the last members it read for a TTL when the topology
// server cannot be read, and then watches every shard.
func TestRingMembership_UnreadableRingKeepsViewForOneTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, factory := newTestRing(t, "a", "b")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b"}, observePeers(t, ring["a"]))

		factory.SetError(errors.New("topo down"))
		advance(testRingHeartbeat)
		assert.Equal(t, []string{"b"}, ring["a"].observe(t.Context(), time.Now()).peers, "the previous members are kept within the TTL")
		advance(testRingHeartbeat * ringTTLBeats)
		assert.Nil(t, ring["a"].observe(t.Context(), time.Now()), "every shard is watched once the members are stale")
		assert.Contains(t, logs.String(), "Failed to read the VTOrc ring members")
		assert.Contains(t, logs.String(), "Failed to register in the VTOrc ring")
	})
}

// TestRingMembership_ReadAfterOutageKeepsLiveMembers verifies that the first
// read after the topology server could not be read for longer than the TTL does
// not remove the registrations of the members that are running. Their
// registrations did not change while the topology server could not be written
// either, so that says nothing about whether they are running.
func TestRingMembership_ReadAfterOutageKeepsLiveMembers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, factory := newTestRing(t, "a", "b")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b"}, observePeers(t, ring["a"]))

		factory.SetError(errors.New("topo down"))
		advance(2 * testRingHeartbeat * ringTTLBeats)
		factory.SetError(nil)

		view := ring["a"].observe(t.Context(), time.Now())
		if assert.NotNil(t, view, "a still knows the ring after the outage") {
			assert.Equal(t, []string{"b"}, view.peers, "b is still counted")
		}
		for _, id := range []string{"a", "b"} {
			_, _, err := ring["a"].conn.Get(t.Context(), path.Join(ring["a"].dir, id))
			require.NoError(t, err, "the registration of %s must not be removed", id)
		}
		assert.Contains(t, logs.String(), "Failed to register in the VTOrc ring")
		assert.Contains(t, logs.String(), "so its members start over", "a read after a gap says that the members start over")
	})
}

// TestRingMembership_UnreadableRegistrationOnlyDropsItsMember verifies that a
// registration that cannot be read does not keep the others from being read. Its
// member is counted for as long as its registration was last seen to change
// within the TTL, and the other members stay counted.
func TestRingMembership_UnreadableRegistrationOnlyDropsItsMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, factory := newTestRing(t, "a", "b", "c")
		for _, member := range ring {
			member.start()
		}
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b", "c"}, observePeers(t, ring["a"]))

		factory.AddOperationError(memorytopo.Get, "/b$", errors.New("unreadable"))
		for range ringTTLBeats - 1 {
			advance(testRingHeartbeat)
			assert.Equal(t, []string{"b", "c"}, observePeers(t, ring["a"]), "b is still counted within the TTL")
		}
		advance(testRingHeartbeat)
		view := ring["a"].observe(t.Context(), time.Now())
		if assert.NotNil(t, view, "a still knows the ring") {
			assert.Equal(t, []string{"c"}, view.peers, "only b is dropped")
		}
		assert.Contains(t, logs.String(), "Failed to read a VTOrc ring member")
	})
}

// TestRingMembership_RingThatIsGoneIsNotKept verifies that a member whose ring
// directory is gone, because every registration was removed, watches every shard
// at once. It is not an unreadable ring, whose last members are kept for a TTL.
func TestRingMembership_RingThatIsGoneIsNotKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a", "b")
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b"}, observePeers(t, ring["a"]))

		for _, id := range []string{"a", "b"} {
			ring[id].stop()
			<-ring[id].done
			require.NoError(t, ring[id].conn.Delete(t.Context(), path.Join(ring[id].dir, id), nil))
		}
		_, err := ring["a"].conn.ListDir(t.Context(), ring["a"].dir, false /* full */)
		require.True(t, topo.IsErrType(err, topo.NoNode), "the ring directory must be gone, got %v", err)

		assert.Nil(t, ring["a"].observe(t.Context(), time.Now()), "a has no registration, so it watches every shard")
	})
}

// TestRingMembership_MemberThatLeavesWhileTheRingIsReadIsDropped verifies that
// a registration that is removed between listing the ring and reading it belongs
// to a member that left, and is dropped at once rather than kept like one that
// cannot be read.
func TestRingMembership_MemberThatLeavesWhileTheRingIsReadIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, factory := newTestRing(t, "a", "b", "c")
		for _, member := range ring {
			member.start()
		}
		synctest.Wait()
		for range 4 {
			observePeers(t, ring["a"])
			advance(testRingHeartbeat)
		}
		require.Equal(t, []string{"b", "c"}, observePeers(t, ring["a"]))

		factory.AddOperationError(memorytopo.Get, "/b$", topo.NewError(topo.NoNode, "b"))
		assert.Equal(t, []string{"c"}, observePeers(t, ring["a"]), "b is dropped without waiting for the TTL")
	})
}

// stalledGetConn is a topology connection whose reads of the registration of
// member, once blocking is set, do not return until their context ends.
type stalledGetConn struct {
	topo.Conn
	member   string
	blocking atomic.Bool
}

func (c *stalledGetConn) Get(ctx context.Context, filePath string) ([]byte, topo.Version, error) {
	if c.blocking.Load() && path.Base(filePath) == c.member {
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	return c.Conn.Get(ctx, filePath)
}

// TestRingMembership_ReadThatRunsOutOfTimeIsAFailedRead verifies that a read
// that cannot reach every registration in the time that it has is a failed read,
// like one that cannot reach the ring: the member keeps its view for a TTL and
// then watches every shard, instead of ranking against a view that shrinks as the
// registrations that it cannot reach lapse.
func TestRingMembership_ReadThatRunsOutOfTimeIsAFailedRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a", "b")
		t.Cleanup(func() { ringCurrentView.Store(nil) })
		stall := &stalledGetConn{Conn: ring["a"].conn, member: "b"}
		ring["a"].conn = stall
		ring["a"].start()
		ring["b"].start()
		synctest.Wait()
		for range 4 {
			ring["a"].refresh(t.Context())
			advance(testRingHeartbeat)
		}
		ring["a"].refresh(t.Context())
		require.NotNil(t, ringCurrentView.Load())
		require.Equal(t, []string{"b"}, ringCurrentView.Load().peers)

		stall.blocking.Store(true)
		for range ringTTLBeats - 1 {
			advance(testRingHeartbeat)
			ring["a"].refresh(t.Context())
			if view := ringCurrentView.Load(); assert.NotNil(t, view, "the previous view is kept within the TTL") {
				assert.Equal(t, []string{"b"}, view.peers)
			}
		}
		advance(testRingHeartbeat)
		ring["a"].refresh(t.Context())
		assert.Nil(t, ringCurrentView.Load(), "every shard is watched once the ring could not be read for a TTL")
		assert.Contains(t, logs.String(), "Failed to read the VTOrc ring members")
	})
}

// TestRingMembership_RegistrationThatNeverChangesIsNeverCounted verifies that a
// registration left behind by an instance that is gone, which a member that
// just started reads for the first time, is not counted and is removed.
func TestRingMembership_RegistrationThatNeverChangesIsNeverCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a")
		ring["a"].start()
		synctest.Wait()
		_, err := ring["a"].conn.Create(t.Context(), path.Join(ring["a"].dir, "gone"), []byte(`{"beat":7}`))
		require.NoError(t, err)

		for range 2 * ringTTLBeats {
			assert.Empty(t, observePeers(t, ring["a"]))
			advance(testRingHeartbeat)
		}
		_, _, err = ring["a"].conn.Get(t.Context(), path.Join(ring["a"].dir, "gone"))
		assert.True(t, topo.IsErrType(err, topo.NoNode), "the stale registration must be removed, got %v", err)
	})
}

// TestRingMembership_RegistrationThatNeverChangesIsNotCountedAfterAGap verifies
// that a registration that was never seen to change is not counted after a gap
// in reading, even though it has been seen for longer than the TTL by then. A gap
// makes the registrations start over, because they could not change while they
// could not be read.
func TestRingMembership_RegistrationThatNeverChangesIsNotCountedAfterAGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logtest.Capture(t, slog.LevelWarn)
		ring, _ := newTestRing(t, "a")
		ring["a"].start()
		synctest.Wait()
		_, err := ring["a"].conn.Create(t.Context(), path.Join(ring["a"].dir, "gone"), []byte(`{"beat":7}`))
		require.NoError(t, err)
		assert.Empty(t, observePeers(t, ring["a"]))

		advance(2 * ringTTLBeats * testRingHeartbeat)
		assert.Empty(t, observePeers(t, ring["a"]), "gone has not changed since it was first seen")
	})
}

// beatBeforeDeleteConn is a topology connection that rewrites the registration
// "gone" just before it is deleted, as its instance does when a heartbeat lands
// in between.
type beatBeforeDeleteConn struct {
	topo.Conn
}

func (c beatBeforeDeleteConn) Delete(ctx context.Context, filePath string, version topo.Version) error {
	if path.Base(filePath) == "gone" {
		if _, err := c.Conn.Update(ctx, filePath, []byte(`{"beat":8}`), nil); err != nil {
			return err
		}
	}
	return c.Conn.Delete(ctx, filePath, version)
}

// TestRingMembership_RegistrationThatChangesWhileItIsRemovedIsKept verifies that
// removing a registration that is found not to change leaves it alone if its
// instance writes it again in the meantime, because that instance is running.
func TestRingMembership_RegistrationThatChangesWhileItIsRemovedIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring, _ := newTestRing(t, "a")
		reader := newRingMembership(beatBeforeDeleteConn{ring["a"].conn}, "a", nil, testRingHeartbeat)
		_, err := reader.conn.Create(t.Context(), path.Join(reader.dir, "gone"), []byte(`{"beat":7}`))
		require.NoError(t, err)

		for range 2 * ringTTLBeats {
			reader.observe(t.Context(), time.Now())
			advance(testRingHeartbeat)
		}
		_, _, err = reader.conn.Get(t.Context(), path.Join(reader.dir, "gone"))
		assert.NoError(t, err, "the registration was written again while it was removed, so it stays")
	})
}

// TestRingMemberID verifies that the id of a ring member, which is the name of
// its registration in the topology server, tells the host name and the port
// apart, so that no two members get the same id. The port is separated from the
// host name by a hyphen and not a colon, which is not known to be accepted in a
// file name by every topology server. A port has no hyphen, so the last hyphen of
// an id always separates the port, whatever the host name contains.
func TestRingMemberID(t *testing.T) {
	assert.Equal(t, "vtorc-0.vtorc-15000", ringMemberID("vtorc-0.vtorc", 15000))
	assert.NotEqual(t, ringMemberID("a1", 5), ringMemberID("a", 15), "the host name and the port cannot be told apart")
	for _, id := range []string{ringMemberID("vtorc-0", 15000), ringMemberID("localhost", 80)} {
		assert.NotContains(t, id, ":")
	}
}

// TestRingMembership_ClustersToWatchSelectTheRing verifies that instances only
// rank shards against instances that watch the same clusters.
func TestRingMembership_ClustersToWatchSelectTheRing(t *testing.T) {
	ring := func(clusters ...string) string {
		return newRingMembership(nil, "a", clusters, testRingHeartbeat).dir
	}
	assert.Equal(t, ring("ks1", "ks2"), ring("ks2", "ks1"), "the order of the clusters does not matter")
	assert.NotEqual(t, ring("ks1"), ring("ks2"))
	assert.NotEqual(t, ring("ks1"), ring())
}
