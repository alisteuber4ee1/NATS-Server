package main

import (
	"errors"
	"sync"
	"testing"
)

func TestProcessAck_FileStorage_Success(t *testing.T) {
	store := NewFileConsumerStore(FileStorage)
	consumer := NewConsumer(store)

	err := consumer.ProcessAck(1)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !store.IsAcked(1) {
		t.Error("Expected sequence 1 to be acked")
	}
	if store.IsPending(1) {
		t.Error("Expected sequence 1 to not be pending")
	}
}

func TestProcessAck_MemoryStorage_Success(t *testing.T) {
	store := NewFileConsumerStore(MemoryStorage)
	consumer := NewConsumer(store)

	err := consumer.ProcessAck(1)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !store.IsAcked(1) {
		t.Error("Expected sequence 1 to be acked")
	}
}

func TestProcessAck_FileStorage_ErrorRollback(t *testing.T) {
	store := NewFileConsumerStore(FileStorage)
	store.SetSyncError(errors.New("disk full"))
	consumer := NewConsumer(store)

	err := consumer.ProcessAck(1)
	if err == nil {
		t.Fatal("Expected error, got nil")
	}

	if store.IsAcked(1) {
		t.Error("Expected sequence 1 to not be acked on error")
	}
	if store.IsPending(1) {
		t.Error("Expected sequence 1 to not be pending on error")
	}
}

func TestProcessAck_GroupCommit(t *testing.T) {
	store := NewFileConsumerStore(FileStorage)
	consumer := NewConsumer(store)

	const numAcks = 50
	var wg sync.WaitGroup
	wg.Add(numAcks)

	for i := uint64(1); i <= numAcks; i++ {
		go func(seq uint64) {
			defer wg.Done()
			err := consumer.ProcessAck(seq)
			if err != nil {
				t.Errorf("Unexpected error for seq %d: %v", seq, err)
			}
		}(i)
	}

	wg.Wait()

	for i := uint64(1); i <= numAcks; i++ {
		if !store.IsAcked(i) {
			t.Errorf("Expected seq %d to be acked", i)
		}
	}

	syncCount := store.GetSyncCount()
	if syncCount >= numAcks {
		t.Errorf("Expected group commit to batch syncs, but got %d syncs for %d ACKs", syncCount, numAcks)
	}
}
