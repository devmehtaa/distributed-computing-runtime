package ha

import (
	"net"
	"testing"
	"time"

	"github.com/devmehtaa/distributed-computing-runtime/internal/scheduler"
)

func TestSingleNodeRaftStoreCommitsSnapshot(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	store, err := NewRaftStore(RaftConfig{NodeID: "node-a", BindAddr: address, DataDir: t.TempDir(), Bootstrap: true})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !store.IsLeader() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !store.IsLeader() {
		t.Fatal("single raft node did not become leader")
	}
	want := scheduler.Snapshot{Pending: []string{"task-a"}}
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	got, err := store.Load()
	if err != nil || len(got.Pending) != 1 || got.Pending[0] != "task-a" {
		t.Fatalf("load = %+v, %v", got, err)
	}
}
