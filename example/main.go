package main

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/arcticOak2/strata"
	"github.com/arcticOak2/strata/config"

	"github.com/hashicorp/raft"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: kvstore <config-file>")
		os.Exit(1)
	}

	cfg, err := config.Load(os.Args[1])
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	s, err := strata.LoadSettings(cfg)
	if err != nil {
		log.Fatalf("load settings: %v", err)
	}

	reg := newFSMRegistry()

	// FSMFactory is only used on worker nodes; ignored on coordinators.
	s.FSMFactory = func(partitionID int32) raft.FSM {
		log.Printf("[%s] creating FSM for partition %d", s.NodeName, partitionID)
		return reg.create(partitionID)
	}

	node, err := strata.NewNode(s)
	if err != nil {
		log.Fatalf("start node: %v", err)
	}

	addr := fmt.Sprintf(":%d", s.HTTPPort)
	log.Printf("[%s] role=%s http=%s", s.NodeName, s.Role, addr)

	go func() {
		if err := http.ListenAndServe(addr, newServer(node, reg)); err != nil {
			log.Fatalf("http: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Printf("[%s] shutting down", s.NodeName)
	if err := node.Close(); err != nil {
		log.Printf("[%s] close: %v", s.NodeName, err)
	}
}
