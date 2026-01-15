package scheduler

import (
	"context"
	"sync"
	"time"

	"delaying-msg-go/internal/timingwheel"

	"go.uber.org/zap"
)

// Ticker manages the timing wheel advancement.
type Ticker struct {
	wheel    *timingwheel.TimingWheel
	interval time.Duration
	taskChan chan<- []string // Channel to send fired task IDs
	logger   *zap.Logger
	stopOnce sync.Once
	stopCh   chan struct{}
}

// NewTicker creates a new ticker for the timing wheel.
func NewTicker(wheel *timingwheel.TimingWheel, taskChan chan<- []string, logger *zap.Logger) *Ticker {
	return &Ticker{
		wheel:    wheel,
		interval: time.Second, // 1 second tick interval
		taskChan: taskChan,
		logger:   logger,
		stopCh:   make(chan struct{}),
	}
}

// Start begins the ticker loop.
func (t *Ticker) Start(ctx context.Context) {
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()

	t.logger.Info("Ticker started", zap.Duration("interval", t.interval))

	for {
		select {
		case <-ctx.Done():
			t.logger.Info("Ticker stopping due to context cancellation")
			return
		case <-t.stopCh:
			t.logger.Info("Ticker stopping")
			return
		case <-ticker.C:
			t.tick()
		}
	}
}

// tick advances the wheel and sends fired tasks to the channel.
func (t *Ticker) tick() {
	firedTasks := t.wheel.Tick()

	if len(firedTasks) > 0 {
		t.logger.Debug("Tick fired tasks",
			zap.Int("count", len(firedTasks)))

		// Non-blocking send to task channel
		select {
		case t.taskChan <- firedTasks:
		default:
			t.logger.Warn("Task channel full, some tasks may be delayed",
				zap.Int("taskCount", len(firedTasks)))
			// Try to send anyway (blocking)
			t.taskChan <- firedTasks
		}
	}
}

// Stop stops the ticker.
func (t *Ticker) Stop() {
	t.stopOnce.Do(func() {
		close(t.stopCh)
	})
}
