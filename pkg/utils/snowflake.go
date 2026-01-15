package utils

import (
	"sync"
	"time"
)

const (
	epoch          = int64(1704067200000) // 2024-01-01 00:00:00 UTC in milliseconds
	nodeBits       = uint(10)
	sequenceBits   = uint(12)
	nodeMax        = int64(-1 ^ (-1 << nodeBits))
	sequenceMask   = int64(-1 ^ (-1 << sequenceBits))
	timeShift      = nodeBits + sequenceBits
	nodeShift      = sequenceBits
)

// Snowflake generates unique IDs using Twitter's Snowflake algorithm.
type Snowflake struct {
	mu        sync.Mutex
	timestamp int64
	node      int64
	sequence  int64
}

// NewSnowflake creates a new Snowflake ID generator with the given node ID.
// Node ID should be unique per instance (0-1023).
func NewSnowflake(node int64) *Snowflake {
	if node < 0 || node > nodeMax {
		node = 0
	}
	return &Snowflake{
		node: node,
	}
}

// Generate creates a new unique Snowflake ID.
func (s *Snowflake) Generate() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UnixMilli()

	if now == s.timestamp {
		s.sequence = (s.sequence + 1) & sequenceMask
		if s.sequence == 0 {
			// Sequence overflow, wait for next millisecond
			for now <= s.timestamp {
				now = time.Now().UnixMilli()
			}
		}
	} else {
		s.sequence = 0
	}

	s.timestamp = now

	id := ((now - epoch) << timeShift) |
		(s.node << nodeShift) |
		s.sequence

	return id
}

// GenerateString creates a new unique Snowflake ID as a string.
func (s *Snowflake) GenerateString() string {
	return FormatID(s.Generate())
}

// FormatID converts an int64 ID to string (base-10).
func FormatID(id int64) string {
	return string(formatInt64(id))
}

func formatInt64(n int64) []byte {
	if n == 0 {
		return []byte("0")
	}

	negative := n < 0
	if negative {
		n = -n
	}

	var buf [20]byte
	i := len(buf)

	for n > 0 {
		i--
		buf[i] = byte(n%10) + '0'
		n /= 10
	}

	if negative {
		i--
		buf[i] = '-'
	}

	return buf[i:]
}
