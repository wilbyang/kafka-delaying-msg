package scheduler

import (
	"context"
	"sync"
	"time"

	"delaying-msg-go/internal/kafka"
	pb "delaying-msg-go/internal/proto"
	"delaying-msg-go/internal/storage"

	"go.uber.org/zap"
)

// Executor handles executing fired tasks by sending messages to Kafka.
type Executor struct {
	storage      storage.Storage
	producer     *kafka.Producer
	taskChan     <-chan []string
	workers      int
	maxRetries   int
	retryBackoff time.Duration
	logger       *zap.Logger
	wg           sync.WaitGroup
	stopCh       chan struct{}
}

// ExecutorConfig holds executor configuration.
type ExecutorConfig struct {
	Workers      int
	MaxRetries   int
	RetryBackoff time.Duration
}

// NewExecutor creates a new task executor.
func NewExecutor(
	storage storage.Storage,
	producer *kafka.Producer,
	taskChan <-chan []string,
	cfg *ExecutorConfig,
	logger *zap.Logger,
) *Executor {
	workers := cfg.Workers
	if workers <= 0 {
		workers = 10
	}

	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 3
	}

	retryBackoff := cfg.RetryBackoff
	if retryBackoff <= 0 {
		retryBackoff = time.Second
	}

	return &Executor{
		storage:      storage,
		producer:     producer,
		taskChan:     taskChan,
		workers:      workers,
		maxRetries:   maxRetries,
		retryBackoff: retryBackoff,
		logger:       logger,
		stopCh:       make(chan struct{}),
	}
}

// Start begins the executor worker pool.
func (e *Executor) Start(ctx context.Context) {
	e.logger.Info("Starting executor", zap.Int("workers", e.workers))

	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go e.worker(ctx, i)
	}
}

// worker processes tasks from the channel.
func (e *Executor) worker(ctx context.Context, id int) {
	defer e.wg.Done()

	e.logger.Debug("Executor worker started", zap.Int("workerID", id))

	for {
		select {
		case <-ctx.Done():
			e.logger.Debug("Executor worker stopping", zap.Int("workerID", id))
			return
		case <-e.stopCh:
			e.logger.Debug("Executor worker stopping", zap.Int("workerID", id))
			return
		case taskIDs, ok := <-e.taskChan:
			if !ok {
				e.logger.Debug("Task channel closed", zap.Int("workerID", id))
				return
			}
			for _, taskID := range taskIDs {
				e.executeTask(ctx, taskID)
			}
		}
	}
}

// executeTask retrieves a message from storage and sends it to Kafka.
func (e *Executor) executeTask(ctx context.Context, taskID string) {
	// Get message from storage
	msg, err := e.storage.Get(taskID)
	if err != nil {
		if err == storage.ErrNotFound {
			e.logger.Debug("Task not found in storage (already executed?)",
				zap.String("taskID", taskID))
			return
		}
		e.logger.Error("Failed to get task from storage",
			zap.String("taskID", taskID),
			zap.Error(err))
		return
	}

	// Send to target topic
	err = e.sendMessage(ctx, msg)
	if err != nil {
		e.logger.Error("Failed to send message to Kafka after retries",
			zap.String("taskID", taskID),
			zap.String("targetTopic", msg.TargetTopic),
			zap.Error(err))
		// TODO: Move to dead letter queue
		return
	}

	// Delete from storage on success
	if err := e.storage.Delete(taskID); err != nil {
		e.logger.Error("Failed to delete task from storage after sending",
			zap.String("taskID", taskID),
			zap.Error(err))
		// Message was sent, so this is not critical (may cause duplicate)
	}

	e.logger.Debug("Task executed successfully",
		zap.String("taskID", taskID),
		zap.String("targetTopic", msg.TargetTopic))
}

// sendMessage sends a message to Kafka with retry.
func (e *Executor) sendMessage(ctx context.Context, msg *pb.DelayedMessage) error {
	return e.producer.SendMessageWithRetry(
		ctx,
		msg.TargetTopic,
		[]byte(msg.OriginalKey),
		msg.Payload,
		msg.Headers,
		e.maxRetries,
		e.retryBackoff,
	)
}

// Stop stops the executor and waits for workers to finish.
func (e *Executor) Stop() {
	close(e.stopCh)
	e.wg.Wait()
	e.logger.Info("Executor stopped")
}

// Wait waits for all workers to finish.
func (e *Executor) Wait() {
	e.wg.Wait()
}
