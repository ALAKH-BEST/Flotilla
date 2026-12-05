package raft_test

import (
	"sync"
	"testing"
	"time"

	"github.com/ALAKH-BEST/flotilla/raft"
	"github.com/ALAKH-BEST/flotilla/simnet"
)

// follower starts node 1 of a three-node cluster that never campaigns and never hears from its
// peers, so a test can feed it AppendEntries messages directly.
func follower(t *testing.T, storage raft.Storage) *raft.Node {
	t.Helper()
	net := simnet.New(3)
	node, err := raft.New(raft.Config{
		ID: 1, Peers: []int{0, 1, 2}, Transport: net.Transport(1), Storage: storage,
		ApplyCh: make(chan raft.ApplyMsg, 4096), Seed: 1,
		ElectionTimeoutMin: time.Hour, ElectionTimeoutMax: 2 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	node.Start()
	t.Cleanup(node.Stop)
	return node
}

// prime has the node accept a leader for term 1, so the term is already saved and the test's held
// save is the one for the entries.
func prime(t *testing.T, n *raft.Node, g *gateStorage) {
	t.Helper()
	if r := n.HandleAppendEntries(&raft.AppendEntriesArgs{Term: 1, LeaderID: 0}); !r.Success {
		t.Fatalf("heartbeat refused: %+v", r)
	}
	for len(g.started) > 0 {
		<-g.started
	}
}

// holdSaves stops saves from finishing until the returned function is called. The test also calls
// it when it ends, so a failed assertion cannot leave the node stuck in a save.
func holdSaves(t *testing.T, g *gateStorage) (release func()) {
	t.Helper()
	gate := g.hold()
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return release
}

func entry(term int, cmd string) raft.Entry { return raft.Entry{Term: term, Command: []byte(cmd)} }

// appendAsync sends one message and delivers the reply on the returned channel.
func appendAsync(n *raft.Node, args *raft.AppendEntriesArgs) chan *raft.AppendEntriesReply {
	done := make(chan *raft.AppendEntriesReply, 1)
	go func() { done <- n.HandleAppendEntries(args) }()
	return done
}

func waitStarted(t *testing.T, g *gateStorage) {
	t.Helper()
	select {
	case <-g.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no save began")
	}
}

func assertPending(t *testing.T, done chan *raft.AppendEntriesReply, why string) {
	t.Helper()
	select {
	case r := <-done:
		t.Fatalf("replied %+v: %s", r, why)
	case <-time.After(150 * time.Millisecond):
	}
}

func assertReply(t *testing.T, done chan *raft.AppendEntriesReply) *raft.AppendEntriesReply {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no reply")
		return nil
	}
}

// A follower must not tell its leader it holds entries before they are on its disk.
func TestFollowerRepliesOnlyOnceTheEntriesAreDurable(t *testing.T) {
	g := newGateStorage(0)
	n := follower(t, g)
	prime(t, n, g)
	release := holdSaves(t, g)
	done := appendAsync(n, &raft.AppendEntriesArgs{Term: 1, LeaderID: 0, Entries: []raft.Entry{entry(1, "a")}})
	waitStarted(t, g)
	assertPending(t, done, "the entry was still being written")
	release()
	if r := assertReply(t, done); !r.Success {
		t.Fatalf("not accepted: %+v", r)
	}
	if saved, _, _ := g.Load(); len(saved.Log) != 2 {
		t.Fatalf("storage holds %d log slots, want the sentinel and the entry", len(saved.Log))
	}
}

// A leader resends what it is not sure arrived. The repeat finds the entries already in the log,
// but they are still being written, so the repeat must wait for them too.
func TestAResentMessageWaitsForTheFirstCopyToBeDurable(t *testing.T) {
	g := newGateStorage(0)
	n := follower(t, g)
	prime(t, n, g)
	release := holdSaves(t, g)
	msg := func() *raft.AppendEntriesArgs {
		return &raft.AppendEntriesArgs{Term: 1, LeaderID: 0, Entries: []raft.Entry{entry(1, "a")}}
	}
	first := appendAsync(n, msg())
	waitStarted(t, g)
	second := appendAsync(n, msg())
	assertPending(t, second, "it only repeated entries that were not yet on disk")
	release()
	if !assertReply(t, first).Success || !assertReply(t, second).Success {
		t.Fatal("a copy was refused")
	}
}

// Messages that arrive while one sync runs are written together by the next, not one by one.
func TestFollowerWritesConcurrentMessagesWithOneSync(t *testing.T) {
	const messages = 12
	g := newGateStorage(0)
	n := follower(t, g)
	prime(t, n, g)
	release := holdSaves(t, g)
	var replies []chan *raft.AppendEntriesReply
	for i := 0; i < messages; i++ {
		replies = append(replies, appendAsync(n, &raft.AppendEntriesArgs{
			Term: 1, LeaderID: 0, PrevLogIndex: i, PrevLogTerm: map[bool]int{true: 0, false: 1}[i == 0],
			Entries: []raft.Entry{entry(1, "x")},
		}))
		time.Sleep(5 * time.Millisecond) // arrive in order, while the first sync is held
	}
	release()
	for i, r := range replies {
		if reply := assertReply(t, r); !reply.Success {
			t.Fatalf("message %d refused: %+v", i, reply)
		}
	}
	saves, lens := g.stats()
	if saves > 4 {
		t.Fatalf("%d messages took %d syncs (%v), want them shared", messages, saves, lens)
	}
	if last := lens[len(lens)-1]; last != messages+1 {
		t.Fatalf("the last sync held %d log slots, want %d", last, messages+1)
	}
}

// If a newer leader rewrites the log while a sync is running, the old leader's message must not be
// answered as a success: the entries it sent may be gone.
func TestFollowerDoesNotAckEntriesAfterANewerLeaderRewroteThem(t *testing.T) {
	g := newGateStorage(0)
	n := follower(t, g)
	prime(t, n, g)
	release := holdSaves(t, g)
	old := appendAsync(n, &raft.AppendEntriesArgs{Term: 1, LeaderID: 0, Entries: []raft.Entry{entry(1, "old")}})
	waitStarted(t, g)
	newer := appendAsync(n, &raft.AppendEntriesArgs{Term: 2, LeaderID: 2, Entries: []raft.Entry{entry(2, "new")}})
	time.Sleep(50 * time.Millisecond)
	release()
	if r := assertReply(t, old); r.Success || r.Term != 2 {
		t.Fatalf("the old leader got %+v, want a refusal that names term 2", r)
	}
	if r := assertReply(t, newer); !r.Success {
		t.Fatalf("the new leader was refused: %+v", r)
	}
	if saved, _, _ := g.Load(); len(saved.Log) != 2 || string(saved.Log[1].Command) != "new" {
		t.Fatalf("storage holds %+v, want only the new leader's entry", saved.Log)
	}
}

// While messages keep arriving, a reply waits only for the entries that were in the log when its
// message came, not for the log to stop growing.
func TestAReplyIsNotHeldBackByLaterMessages(t *testing.T) {
	const messages = 300
	g := newGateStorage(3 * time.Millisecond)
	n := follower(t, g)
	prime(t, n, g)
	var replies []chan *raft.AppendEntriesReply
	start := time.Now()
	firstAt := make(chan time.Duration, 1) // when the first message was answered
	for i := 0; i < messages; i++ {
		prevTerm := 1
		if i == 0 {
			prevTerm = 0
		}
		args := &raft.AppendEntriesArgs{
			Term: 1, LeaderID: 0, PrevLogIndex: i, PrevLogTerm: prevTerm, Entries: []raft.Entry{entry(1, "x")},
		}
		done := make(chan *raft.AppendEntriesReply, 1)
		replies = append(replies, done)
		go func() {
			r := n.HandleAppendEntries(args)
			if args.PrevLogIndex == 0 {
				firstAt <- time.Since(start)
			}
			done <- r
		}()
		time.Sleep(500 * time.Microsecond)
	}
	select {
	case r := <-replies[0]:
		if !r.Success {
			t.Fatalf("the first message was refused: %+v", r)
		}
		if took := <-firstAt; took > 100*time.Millisecond {
			t.Fatalf("the first reply took %v, later messages kept it waiting", took)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first message never got a reply")
	}
	for _, r := range replies[1:] {
		assertReply(t, r)
	}
}
