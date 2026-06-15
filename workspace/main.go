package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// StorageType defines the type of storage used by the consumer.
type StorageType int

const (
	MemoryStorage StorageType = iota
	FileStorage
)

// ConsumerStore interface defines the storage operations for a consumer.
type ConsumerStore interface {
	StorageType() StorageType
	AddPendingAck(seq uint64)
	ConfirmAcks(seqs []uint64) error
	RollbackAcks(seqs []uint64)
	IsAcked(seq uint64) bool
	IsPending(seq uint64) bool
}

// FileConsumerStore implements ConsumerStore for file-backed storage.
type FileConsumerStore struct {
	mu          sync.Mutex
	storageType StorageType
	acks        map[uint64]bool
	pendingAcks map[uint64]bool
	syncErr     error
	syncCount   int32
}

func NewFileConsumerStore(st StorageType) *FileConsumerStore {
	return &FileConsumerStore{
		storageType: st,
		acks:        make(map[uint64]bool),
		pendingAcks: make(map[uint64]bool),
	}
}

func (s *FileConsumerStore) StorageType() StorageType {
	return s.storageType
}

func (s *FileConsumerStore) AddPendingAck(seq uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pendingAcks[seq] = true
}

func (s *FileConsumerStore) ConfirmAcks(seqs []uint64) error {
	s.mu.Lock()
	err := s.syncErr
	s.mu.Unlock()
	if err != nil {
		return err
	}

	// Simulate fsync / disk write delay
	time.Sleep(5 * time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	atomic.AddInt32(&s.syncCount, 1)
	for _, seq := range seqs {
		s.acks[seq] = true
		delete(s.pendingAcks, seq)
	}
	return nil
}

func (s *FileConsumerStore) RollbackAcks(seqs []uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, seq := range seqs {
		delete(s.pendingAcks, seq)
	}
}

func (s *FileConsumerStore) IsAcked(seq uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.acks[seq]
}

func (s *FileConsumerStore) IsPending(seq uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingAcks[seq]
}

func (s *FileConsumerStore) SetSyncError(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncErr = err
}

func (s *FileConsumerStore) GetSyncCount() int32 {
	return atomic.LoadInt32(&s.syncCount)
}

// Batch represents a group of ACKs to be synced together.
type Batch struct {
	seqs []uint64
	err  error
	done chan struct{}
}

// GroupCommitter manages batching and group committing of sync operations.
type GroupCommitter struct {
	mu           sync.Mutex
	currentBatch *Batch
	syncFunc     func(seqs []uint64) error
}

func NewGroupCommitter(syncFunc func(seqs []uint64) error) *GroupCommitter {
	return &GroupCommitter{
		syncFunc: syncFunc,
	}
}

func (gc *GroupCommitter) Commit(seq uint64) error { 
	gc.mu.Lock()
	if gc.currentBatch == nil {
		gc.currentBatch = &Batch{
			done: make(chan struct{}),
		}
		go gc.triggerCommit(gc.currentBatch)
	}

	batch := gc.currentBatch
	batch.seqs = append(batch.seqs, seq)
	gc.mu.Unlock()

	<-batch.done
	return batch.err
}

func (gc *GroupCommitter) triggerCommit(batch *Batch) {
	// Wait a short duration to allow other concurrent ACKs to join the batch
	time.Sleep(2 * time.Millisecond)

	gc.mu.Lock()
	if gc.currentBatch == batch {
		gc.currentBatch = nil
	}
	gc.mu.Unlock()

	batch.err = gc.syncFunc(batch.seqs)
	close(batch.done)
}

// Consumer manages message processing and acknowledgments.
type Consumer struct {
	store     ConsumerStore
	committer *GroupCommitter
}

func NewConsumer(store ConsumerStore) *Consumer {
	c := &Consumer{
		store: store,
	}
	if store.StorageType() == FileStorage {
		c.committer = NewGroupCommitter(store.ConfirmAcks)
	}
	return c
}

func (c *Consumer) ProcessAck(seq uint64) error {
	if c.store.IsAcked(seq) {
		return nil
	}

	c.store.AddPendingAck(seq)

	if c.store.StorageType() == FileStorage {
		err := c.committer.Commit(seq)
		if err != nil {
			c.store.RollbackAcks([]uint64{seq})
			return fmt.Errorf("failed to sync ack to disk: %w", err)
		}
	} else {
		// Memory storage: confirm immediately without group commit or disk sync
		if err := c.store.ConfirmAcks([]uint64{seq}); err != nil {
			c.store.RollbackAcks([]uint64{seq})
			return err
		}
	}

	return nil
}

func main() {
	fmt.Println("Running JetStream Consumer ACK Durability Simulation...")

	// 1. Test Synchronous Flush & Durability
	fmt.Println("\n--- Test 1: Synchronous Flush & Durability ---")
	store := NewFileConsumerStore(FileStorage)
	consumer := NewConsumer(store)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := consumer.ProcessAck(101)
		if err != nil {
			fmt.Printf("Error processing ACK 101: %v\n", err)
		} else {
			fmt.Println("ACK 101 successfully processed and synced to disk.")
		}
	}()

	// Wait a bit and verify it is pending but not yet acked (during the sync delay)
	time.Sleep(1 * time.Millisecond)
	if store.IsPending(101) && !store.IsAcked(101) {
		fmt.Println("Verified: ACK 101 is pending and NOT yet finalized before sync completes.")
	} else {
		fmt.Println("Failed: ACK 101 state check before sync.")
	}

	wg.Wait()
	if store.IsAcked(101) && !store.IsPending(101) {
		fmt.Println("Verified: ACK 101 is fully finalized after sync completes.")
	} else {
		fmt.Println("Failed: ACK 101 state check after sync.")
	}

	// 2. Test Configurable/Conditional Syncing (Memory Storage)
	fmt.Println("\n--- Test 2: Memory Storage (No Disk Sync) ---")
	memStore := NewFileConsumerStore(MemoryStorage)
	memConsumer := NewConsumer(memStore)

	start := time.Now()
	err := memConsumer.ProcessAck(201)
	duration := time.Since(start)

	if err == nil && memStore.IsAcked(201) {
		fmt.Printf("Verified: Memory storage ACK processed successfully in %v (should be very fast).\n", duration)
	} else {
		fmt.Println("Failed: Memory storage ACK processing.")
	}

	// 3. Test Error Handling & Rollback
	fmt.Println("\n--- Test 3: Error Handling & Rollback ---")
	errStore := NewFileConsumerStore(FileStorage)
	errStore.SetSyncError(errors.New("disk full"))
	errConsumer := NewConsumer(errStore)

	err = errConsumer.ProcessAck(301)
	if err != nil && errStore.IsAcked(301) == false && errStore.IsPending(301) == false {
		fmt.Printf("Verified: ACK failed with error: %v. State rolled back successfully.\n", err)
	} else {
		fmt.Println("Failed: Error handling or rollback.")
	}

	// 4. Test Group Commit Performance
	fmt.Println("\n--- Test 4: Group Commit Performance ---")
	perfStore := NewFileConsumerStore(FileStorage)
	perfConsumer := NewConsumer(perfStore)

	const numAcks = 100
	var perfWg sync.WaitGroup
	perfWg.Add(numAcks)

	start = time.Now()
	for i := uint64(1); i <= numAcks; i++ {
		go func(seq uint64) {
			defer perfWg.Done()
			_ = perfConsumer.ProcessAck(seq)
		}(i)
	}
	perfWg.Wait()
	duration = time.Since(start)

	syncCount := perfStore.GetSyncCount()
	fmt.Printf("Processed %d ACKs in %v.\n", numAcks, duration)
	fmt.Printf("Total disk sync operations: %d (expected much less than %d due to batching).\n", syncCount, numAcks)
	if syncCount < numAcks {
		fmt.Println("Verified: Group commit successfully batched multiple ACKs into fewer sync operations.")
	} else {
		fmt.Println("Failed: Group commit did not batch operations.")
	}
}
