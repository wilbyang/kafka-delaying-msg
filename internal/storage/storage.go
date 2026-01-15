package storage

import (
	pb "delaying-msg-go/internal/proto"
)

// Storage defines the interface for message persistence.
type Storage interface {
	// Put stores a delayed message.
	Put(msg *pb.DelayedMessage) error

	// Get retrieves a message by ID.
	Get(id string) (*pb.DelayedMessage, error)

	// Delete removes a message by ID.
	Delete(id string) error

	// ScanPending retrieves all messages with deliver_time <= beforeTime.
	ScanPending(beforeTime int64) ([]*pb.DelayedMessage, error)

	// ScanAll retrieves all stored messages (for recovery).
	ScanAll() ([]*pb.DelayedMessage, error)

	// Close closes the storage.
	Close() error
}
