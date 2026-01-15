package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "delaying-msg-go/internal/proto"
)

func TestBoltStorage(t *testing.T) {
	// Create temp directory
	tmpDir, err := os.MkdirTemp("", "bolttest")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.db")
	storage, err := NewBoltStorage(dbPath)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	// Test Put and Get
	msg := &pb.DelayedMessage{
		Id:           "test-1",
		TargetTopic:  "target-topic",
		Payload:      []byte("test payload"),
		DelaySeconds: 60,
		CreateTime:   time.Now().Unix(),
		DeliverTime:  time.Now().Unix() + 60,
		OriginalKey:  "key-1",
		Headers:      map[string]string{"header1": "value1"},
	}

	if err := storage.Put(msg); err != nil {
		t.Fatalf("Failed to put message: %v", err)
	}

	retrieved, err := storage.Get("test-1")
	if err != nil {
		t.Fatalf("Failed to get message: %v", err)
	}

	if retrieved.Id != msg.Id {
		t.Errorf("ID mismatch: got %s, want %s", retrieved.Id, msg.Id)
	}
	if retrieved.TargetTopic != msg.TargetTopic {
		t.Errorf("TargetTopic mismatch: got %s, want %s", retrieved.TargetTopic, msg.TargetTopic)
	}
	if string(retrieved.Payload) != string(msg.Payload) {
		t.Errorf("Payload mismatch")
	}

	// Test Get non-existent
	_, err = storage.Get("non-existent")
	if err != ErrNotFound {
		t.Errorf("Expected ErrNotFound, got %v", err)
	}

	// Test Delete
	if err := storage.Delete("test-1"); err != nil {
		t.Fatalf("Failed to delete message: %v", err)
	}

	_, err = storage.Get("test-1")
	if err != ErrNotFound {
		t.Errorf("Expected ErrNotFound after delete, got %v", err)
	}
}

func TestBoltStorageScanPending(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "bolttest")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.db")
	storage, err := NewBoltStorage(dbPath)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	now := time.Now().Unix()

	// Add messages with different delivery times
	messages := []*pb.DelayedMessage{
		{Id: "msg-1", TargetTopic: "topic", DeliverTime: now - 10},  // Past
		{Id: "msg-2", TargetTopic: "topic", DeliverTime: now + 10},  // Near future
		{Id: "msg-3", TargetTopic: "topic", DeliverTime: now + 100}, // Far future
	}

	for _, msg := range messages {
		if err := storage.Put(msg); err != nil {
			t.Fatalf("Failed to put message: %v", err)
		}
	}

	// Scan for messages due before now+50
	pending, err := storage.ScanPending(now + 50)
	if err != nil {
		t.Fatalf("Failed to scan pending: %v", err)
	}

	if len(pending) != 2 {
		t.Errorf("Expected 2 pending messages, got %d", len(pending))
	}
}

func TestBoltStorageScanAll(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "bolttest")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.db")
	storage, err := NewBoltStorage(dbPath)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	// Add multiple messages
	for i := 0; i < 5; i++ {
		msg := &pb.DelayedMessage{
			Id:          string(rune('a' + i)),
			TargetTopic: "topic",
			DeliverTime: time.Now().Unix() + int64(i*10),
		}
		if err := storage.Put(msg); err != nil {
			t.Fatalf("Failed to put message: %v", err)
		}
	}

	all, err := storage.ScanAll()
	if err != nil {
		t.Fatalf("Failed to scan all: %v", err)
	}

	if len(all) != 5 {
		t.Errorf("Expected 5 messages, got %d", len(all))
	}
}

func TestBoltStorageCount(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "bolttest")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.db")
	storage, err := NewBoltStorage(dbPath)
	if err != nil {
		t.Fatalf("Failed to create storage: %v", err)
	}
	defer storage.Close()

	count, err := storage.Count()
	if err != nil {
		t.Fatalf("Failed to get count: %v", err)
	}
	if count != 0 {
		t.Errorf("Expected 0, got %d", count)
	}

	// Add messages
	for i := 0; i < 3; i++ {
		msg := &pb.DelayedMessage{
			Id:          string(rune('a' + i)),
			TargetTopic: "topic",
		}
		storage.Put(msg)
	}

	count, err = storage.Count()
	if err != nil {
		t.Fatalf("Failed to get count: %v", err)
	}
	if count != 3 {
		t.Errorf("Expected 3, got %d", count)
	}
}
