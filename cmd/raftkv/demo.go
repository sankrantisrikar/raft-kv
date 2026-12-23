package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"

	"github.com/sankrantisrikar/raft-kv/demo"
	"github.com/sankrantisrikar/raft-kv/sim"
)

func runDemo(args []string) error {
	flags := flag.NewFlagSet("demo", flag.ExitOnError)
	address := flags.String("addr", "127.0.0.1:0", "where to serve the page (port 0: any free port)")
	open := flags.Bool("open", true, "open the page in a browser")
	story := flags.String("story", "", "only write the guided simulation to this file")
	flags.Parse(args)
	if *story != "" {
		return writeStory(*story)
	}

	dir, err := os.MkdirTemp("", "raft-kv-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	d, err := demo.New(binary, dir)
	if err != nil {
		return err
	}
	defer d.Close()

	// The port is open before the address is printed, so a browser can connect at once.
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	link := "http://" + listener.Addr().String() + "/"
	failed := make(chan error, 1)
	go func() { failed <- http.Serve(listener, d.Handler()) }()
	fmt.Printf("raft-kv demo: %s\nThree node processes are running. Press Ctrl-C to stop them.\n", link)
	if *open {
		openBrowser(link)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	select {
	case <-stop:
		return nil
	case err := <-failed:
		return err
	}
}

func writeStory(path string) error {
	line, err := sim.RecordStory(sim.StorySeed)
	if err != nil {
		return err
	}
	text, err := json.Marshal(line)
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(text, '\n'), 0o644)
}

func openBrowser(link string) {
	name := "xdg-open"
	if runtime.GOOS == "darwin" {
		name = "open"
	}
	if err := exec.Command(name, link).Start(); err != nil {
		fmt.Println("Open the address above in a browser.")
	}
}
