package cluster

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/client"
	"github.com/sankrantisrikar/raft-kv/kv"
	"github.com/sankrantisrikar/raft-kv/lincheck"
	"github.com/sankrantisrikar/raft-kv/raft"
)

func startCluster(t *testing.T) *Cluster {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "raftkv")
	if out, err := exec.Command("go", "build", "-o", binary, "../cmd/raftkv").CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	c, err := Start(binary, t.TempDir(), 3, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	return c
}

func do(t *testing.T, c *client.Client, q api.Request) api.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := c.Do(ctx, q)
	if err != nil {
		t.Fatalf("%+v: %v", q, err)
	}
	return r
}

func TestValueSurvivesTheDeathOfEveryNode(t *testing.T) {
	c := startCluster(t)
	user := client.New(c.Clients)
	defer user.Close()
	do(t, user, api.Request{Op: "put", Key: "k", Value: "kept"})
	for id := raft.NodeID(1); id <= 3; id++ {
		c.Kill(id)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		if err := c.Restart(id); err != nil {
			t.Fatal(err)
		}
	}
	if r := do(t, user, api.Request{Op: "get", Key: "k"}); r.Value != "kept" {
		t.Fatalf("value after a full restart is %q", r.Value)
	}
}

func TestNoAnswerWithoutAMajority(t *testing.T) {
	c := startCluster(t)
	leader, err := c.WaitForLeader(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		if id != leader {
			c.Kill(id)
		}
	}
	user := client.New(c.Clients)
	defer user.Close()
	for _, op := range []string{"put", "get"} {
		ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
		if r, err := user.Do(ctx, api.Request{Op: op, Key: "k", Value: "v"}); err == nil {
			t.Errorf("%s was answered by one node of three: %+v", op, r)
		}
		cancel()
	}
}

func TestBadRequestsAreRefused(t *testing.T) {
	c := startCluster(t)
	user := client.New(c.Clients)
	defer user.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := user.Do(ctx, api.Request{Op: "drop table"}); err == nil {
		t.Error("an unknown operation was accepted")
	}
}

// Clients work while leaders are killed with SIGKILL. Then the real history is checked.
func TestRealClusterIsLinearizableWhileLeadersDie(t *testing.T) {
	c := startCluster(t)
	var (
		mu      sync.Mutex
		history lincheck.History
		wg      sync.WaitGroup
		start   = time.Now()
		stop    = make(chan struct{})
	)
	for i := range 6 {
		wg.Go(func() {
			user := client.New(c.Clients)
			defer user.Close()
			for n := 1; ; n++ {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(rand.IntN(8)) * time.Millisecond):
				}
				q := api.Request{Op: "get", Key: string(rune('a' + rand.IntN(3)))}
				if rand.IntN(2) == 0 {
					q.Op, q.Value = "append", fmt.Sprintf("%d.%d ", i, n)
					if rand.IntN(3) == 0 {
						q.Op = "put"
					}
				}
				command := kv.Command{Client: uint64(i + 1), Seq: uint64(n), Op: api.ParseOp(q.Op), Key: q.Key, Value: q.Value}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				call := time.Since(start)
				r, err := user.Do(ctx, q)
				ret := time.Since(start)
				cancel()
				mu.Lock()
				if err != nil {
					history.GaveUp(command, int64(call))
				} else {
					history.Answered(command, int64(call), int64(ret), kv.Result{Value: r.Value, OK: r.OK, Stale: r.Stale})
				}
				mu.Unlock()
			}
		})
	}
	kills := 0
	for range 4 {
		time.Sleep(400 * time.Millisecond)
		leader, err := c.WaitForLeader(5 * time.Second)
		if err != nil {
			t.Error(err)
			break
		}
		c.Kill(leader)
		kills++
		time.Sleep(500 * time.Millisecond)
		if err := c.Restart(leader); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d operations, %d leaders killed", history.Len(), kills)
	if history.Len() < 200 {
		t.Errorf("only %d operations, too few to mean anything", history.Len())
	}
	if v := history.Check(); v != lincheck.Linearizable {
		t.Errorf("verdict %d", v)
	}
}
