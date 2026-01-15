package storage

import (
	"time"

	pb "delaying-msg-go/internal/proto"
	"delaying-msg-go/internal/timingwheel"

	"go.uber.org/zap"
)

// Recovery handles loading persisted messages into the timing wheel on startup.
type Recovery struct {
	storage Storage
	wheel   *timingwheel.TimingWheel
	logger  *zap.Logger
}

// NewRecovery creates a new recovery handler.
func NewRecovery(storage Storage, wheel *timingwheel.TimingWheel, logger *zap.Logger) *Recovery {
	return &Recovery{
		storage: storage,
		wheel:   wheel,
		logger:  logger,
	}
}

// RecoverPendingMessages loads all pending messages from storage into the timing wheel.
// Returns the number of recovered messages.
func (r *Recovery) RecoverPendingMessages() (int, error) {
	r.logger.Info("Starting message recovery from storage")

	// Get all messages from storage
	messages, err := r.storage.ScanAll()
	if err != nil {
		r.logger.Error("Failed to scan messages from storage", zap.Error(err))
		return 0, err
	}

	now := time.Now().Unix()
	recovered := 0
	expired := 0

	for _, msg := range messages {
		// Calculate remaining delay
		remaining := msg.DeliverTime - now

		if remaining <= 0 {
			// Message is already expired, will be executed immediately
			expired++
			remaining = 0
		}

		// Add to timing wheel
		if err := r.wheel.AddTask(msg.Id, remaining); err != nil {
			r.logger.Warn("Failed to add task to timing wheel during recovery",
				zap.String("id", msg.Id),
				zap.Error(err))
			continue
		}
		recovered++
	}

	r.logger.Info("Message recovery completed",
		zap.Int("total", len(messages)),
		zap.Int("recovered", recovered),
		zap.Int("expired", expired))

	return recovered, nil
}

// RecoverStats holds statistics about the recovery process.
type RecoverStats struct {
	Total     int
	Recovered int
	Expired   int
	Failed    int
}

// RecoverWithStats performs recovery and returns detailed statistics.
func (r *Recovery) RecoverWithStats() (*RecoverStats, error) {
	r.logger.Info("Starting message recovery from storage")

	messages, err := r.storage.ScanAll()
	if err != nil {
		r.logger.Error("Failed to scan messages from storage", zap.Error(err))
		return nil, err
	}

	stats := &RecoverStats{
		Total: len(messages),
	}

	now := time.Now().Unix()

	for _, msg := range messages {
		remaining := msg.DeliverTime - now

		if remaining <= 0 {
			stats.Expired++
			remaining = 0
		}

		if err := r.wheel.AddTask(msg.Id, remaining); err != nil {
			stats.Failed++
			r.logger.Warn("Failed to add task during recovery",
				zap.String("id", msg.Id),
				zap.Error(err))
			continue
		}
		stats.Recovered++
	}

	r.logger.Info("Message recovery completed",
		zap.Int("total", stats.Total),
		zap.Int("recovered", stats.Recovered),
		zap.Int("expired", stats.Expired),
		zap.Int("failed", stats.Failed))

	return stats, nil
}

// FilterExpiredMessages returns messages that have passed their delivery time.
func FilterExpiredMessages(messages []*pb.DelayedMessage) []*pb.DelayedMessage {
	now := time.Now().Unix()
	var expired []*pb.DelayedMessage

	for _, msg := range messages {
		if msg.DeliverTime <= now {
			expired = append(expired, msg)
		}
	}
	return expired
}

// FilterPendingMessages returns messages that are still pending.
func FilterPendingMessages(messages []*pb.DelayedMessage) []*pb.DelayedMessage {
	now := time.Now().Unix()
	var pending []*pb.DelayedMessage

	for _, msg := range messages {
		if msg.DeliverTime > now {
			pending = append(pending, msg)
		}
	}
	return pending
}
