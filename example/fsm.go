package main

import (
	"bytes"
	"encoding/gob"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// kvCmd is a single write operation committed to the Raft log.
type kvCmd struct {
	Op    string // "set" | "del"
	Key   string
	Value string
}

// KVFSM is an in-memory key-value state machine that implements raft.FSM.
// One instance is created per partition by the FSMFactory in main.
type KVFSM struct {
	mu   sync.RWMutex
	data map[string]string
}

func newKVFSM() *KVFSM {
	return &KVFSM{data: make(map[string]string)}
}

// Apply is called by Raft once a log entry is committed by a quorum.
func (f *KVFSM) Apply(log *raft.Log) interface{} {
	var cmd kvCmd
	if err := gob.NewDecoder(bytes.NewReader(log.Data)).Decode(&cmd); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch cmd.Op {
	case "set":
		f.data[cmd.Key] = cmd.Value
	case "del":
		delete(f.data, cmd.Key)
	}
	return nil
}

// Get reads a key directly from the in-memory map (non-linearizable, potentially stale).
func (f *KVFSM) Get(key string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.data[key]
	return v, ok
}

// Snapshot serializes the current state so Raft can truncate its log and send
// the state to lagging followers in a single shot.
func (f *KVFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	clone := make(map[string]string, len(f.data))
	for k, v := range f.data {
		clone[k] = v
	}
	f.mu.RUnlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(clone); err != nil {
		return nil, err
	}
	return &kvSnapshot{data: buf.Bytes()}, nil
}

// Restore replaces the entire in-memory state from a Raft snapshot.
func (f *KVFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var m map[string]string
	if err := gob.NewDecoder(rc).Decode(&m); err != nil {
		return err
	}
	f.mu.Lock()
	f.data = m
	f.mu.Unlock()
	return nil
}

type kvSnapshot struct{ data []byte }

func (s *kvSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *kvSnapshot) Release() {}

// fsmRegistry maps partition IDs to their KVFSM instances.
// Written by FSMFactory (called on Bootstrap) and read by HTTP handlers.
type fsmRegistry struct {
	mu   sync.RWMutex
	fsms map[int32]*KVFSM
}

func newFSMRegistry() *fsmRegistry {
	return &fsmRegistry{fsms: make(map[int32]*KVFSM)}
}

func (r *fsmRegistry) create(partitionID int32) *KVFSM {
	f := newKVFSM()
	r.mu.Lock()
	r.fsms[partitionID] = f
	r.mu.Unlock()
	return f
}

func (r *fsmRegistry) get(partitionID int32) (*KVFSM, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.fsms[partitionID]
	return f, ok
}
