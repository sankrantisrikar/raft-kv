package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/sankrantisrikar/raft-kv/api"
	"github.com/sankrantisrikar/raft-kv/client"
	"github.com/sankrantisrikar/raft-kv/raft"
	"github.com/sankrantisrikar/raft-kv/server"
)

func runServe(args []string) error {
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	id := flags.Int("id", 1, "this node's ID, from 1")
	peers := flags.String("peers", "127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103", "node addresses in ID order")
	clients := flags.String("clients", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "client addresses in ID order")
	dir := flags.String("dir", "data", "folder for the log")
	noSync := flags.Bool("unsafe-no-sync", false, "do not flush to disk (benchmark only)")
	flags.Parse(args)

	cfg := server.Config{
		ID: raft.NodeID(*id), Peers: strings.Split(*peers, ","), Clients: strings.Split(*clients, ","),
		Dir: *dir, NoSync: *noSync,
	}
	if *id < 1 || *id > len(cfg.Peers) || len(cfg.Peers) != len(cfg.Clients) {
		return fmt.Errorf("-id must name one of the addresses, and both lists must have the same length")
	}
	if info, err := os.Stdin.Stat(); err == nil && info.Mode()&os.ModeNamedPipe != 0 {
		go func() { // Started by another program: do not outlive it.
			io.Copy(io.Discard, os.Stdin)
			os.Exit(0)
		}()
	}
	return server.Run(cfg)
}

func runDo(args []string) error {
	flags := flag.NewFlagSet("do", flag.ExitOnError)
	clients := flags.String("clients", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "client addresses in ID order")
	timeout := flags.Duration("timeout", 5*time.Second, "how long to try")
	flags.Parse(args)
	words := append(flags.Args(), "", "", "", "")
	q := api.Request{Op: words[0], Key: words[1], Value: words[2]}
	if q.Op == "cas" {
		q.Expect, q.Value = words[2], words[3]
	}
	c := client.New(strings.Split(*clients, ","))
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	r, err := c.Do(ctx, q)
	if err != nil {
		return err
	}
	fmt.Printf("%s %t (leader: node %d)\n", r.Value, r.OK, r.Leader)
	return nil
}
