package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	pb "delaying-msg-go/internal/proto"

	bolt "go.etcd.io/bbolt"
)

var (
	// Bucket names
	messageBucket   = []byte("messages")
	timeIndexBucket = []byte("time_index")

	ErrNotFound = errors.New("message not found")
)

// BoltStorage implements Storage interface using BoltDB.
type BoltStorage struct {
	db *bolt.DB
}

// NewBoltStorage creates a new BoltDB storage instance.
func NewBoltStorage(dbPath string) (*BoltStorage, error) {
	// Ensure directory exists
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	// Open database
	db, err := bolt.Open(dbPath, 0600, &bolt.Options{
		Timeout: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}

	// Create buckets
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(messageBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists(timeIndexBucket); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}

	return &BoltStorage{db: db}, nil
}

// Put stores a delayed message.
func (s *BoltStorage) Put(msg *pb.DelayedMessage) error {
	// Serialize message
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	return s.db.Update(func(tx *bolt.Tx) error {
		// Store in messages bucket
		msgBkt := tx.Bucket(messageBucket)
		if err := msgBkt.Put([]byte(msg.Id), data); err != nil {
			return err
		}

		// Store in time index bucket (deliverTime + id as key)
		idxBkt := tx.Bucket(timeIndexBucket)
		indexKey := makeTimeIndexKey(msg.DeliverTime, msg.Id)
		return idxBkt.Put(indexKey, []byte(msg.Id))
	})
}

// Get retrieves a message by ID.
func (s *BoltStorage) Get(id string) (*pb.DelayedMessage, error) {
	var msg pb.DelayedMessage

	err := s.db.View(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(messageBucket)
		data := bkt.Get([]byte(id))
		if data == nil {
			return ErrNotFound
		}
		return json.Unmarshal(data, &msg)
	})

	if err != nil {
		return nil, err
	}
	return &msg, nil
}

// Delete removes a message by ID.
func (s *BoltStorage) Delete(id string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		msgBkt := tx.Bucket(messageBucket)

		// First get the message to find its deliver time
		data := msgBkt.Get([]byte(id))
		if data == nil {
			return nil // Already deleted
		}

		var msg pb.DelayedMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			// If we can't unmarshal, just delete from messages bucket
			return msgBkt.Delete([]byte(id))
		}

		// Delete from messages bucket
		if err := msgBkt.Delete([]byte(id)); err != nil {
			return err
		}

		// Delete from time index bucket
		idxBkt := tx.Bucket(timeIndexBucket)
		indexKey := makeTimeIndexKey(msg.DeliverTime, id)
		return idxBkt.Delete(indexKey)
	})
}

// ScanPending retrieves all messages with deliver_time <= beforeTime.
func (s *BoltStorage) ScanPending(beforeTime int64) ([]*pb.DelayedMessage, error) {
	var messages []*pb.DelayedMessage

	err := s.db.View(func(tx *bolt.Tx) error {
		idxBkt := tx.Bucket(timeIndexBucket)
		msgBkt := tx.Bucket(messageBucket)

		c := idxBkt.Cursor()
		maxKey := makeTimeIndexKey(beforeTime+1, "") // Upper bound (exclusive)

		for k, v := c.First(); k != nil; k, v = c.Next() {
			// Check if key is beyond our time range
			if compareTimeIndexKey(k, maxKey) >= 0 {
				break
			}

			// Get the message
			data := msgBkt.Get(v)
			if data != nil {
				var msg pb.DelayedMessage
				if err := json.Unmarshal(data, &msg); err == nil {
					messages = append(messages, &msg)
				}
			}
		}
		return nil
	})

	return messages, err
}

// ScanAll retrieves all stored messages.
func (s *BoltStorage) ScanAll() ([]*pb.DelayedMessage, error) {
	var messages []*pb.DelayedMessage

	err := s.db.View(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(messageBucket)
		return bkt.ForEach(func(k, v []byte) error {
			var msg pb.DelayedMessage
			if err := json.Unmarshal(v, &msg); err == nil {
				messages = append(messages, &msg)
			}
			return nil
		})
	})

	return messages, err
}

// Close closes the BoltDB database.
func (s *BoltStorage) Close() error {
	return s.db.Close()
}

// Count returns the number of stored messages.
func (s *BoltStorage) Count() (int, error) {
	var count int
	err := s.db.View(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(messageBucket)
		count = bkt.Stats().KeyN
		return nil
	})
	return count, err
}

// makeTimeIndexKey creates a key for the time index bucket.
// Format: 8 bytes (big-endian timestamp) + message ID
func makeTimeIndexKey(deliverTime int64, id string) []byte {
	key := make([]byte, 8+len(id))
	binary.BigEndian.PutUint64(key[:8], uint64(deliverTime))
	copy(key[8:], id)
	return key
}

// compareTimeIndexKey compares two time index keys.
func compareTimeIndexKey(a, b []byte) int {
	// Compare timestamps first (first 8 bytes)
	if len(a) < 8 || len(b) < 8 {
		if len(a) < len(b) {
			return -1
		}
		if len(a) > len(b) {
			return 1
		}
		return 0
	}

	timeA := binary.BigEndian.Uint64(a[:8])
	timeB := binary.BigEndian.Uint64(b[:8])

	if timeA < timeB {
		return -1
	}
	if timeA > timeB {
		return 1
	}
	return 0
}
