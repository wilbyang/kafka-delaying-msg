package scheduler

import (
	"context"
	"errors"
	"sync"
	"time"

	"delaying-msg-go/internal/kafka"
	pb "delaying-msg-go/internal/proto"
	"delaying-msg-go/internal/storage"
	"delaying-msg-go/internal/timingwheel"
	"delaying-msg-go/pkg/utils"

	"go.uber.org/zap"
)

var (
	ErrSchedulerStopped = errors.New("scheduler has been stopped")
	ErrInvalidDelay     = errors.New("invalid delay duration")
)

// Scheduler orchestrates the delayed message system.
type Scheduler struct {
	storage   storage.Storage
	wheel     *timingwheel.TimingWheel
	producer  *kafka.Producer
	consumer  *kafka.Consumer
	ticker    *Ticker
	executor  *Executor
	snowflake *utils.Snowflake
	logger    *zap.Logger

	taskChan chan []string
	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// Config holds scheduler configuration.
type Config struct {
	// Storage
	DBPath string

	// Kafka
	KafkaBrokers  []string
	DelayTopic    string
	ConsumerGroup string

	// Executor
	ExecutorWorkers   int
	ExecutorQueueSize int
	MaxRetry          int
	RetryBackoffMs    int

	// Node ID for Snowflake (0-1023)
	NodeID int64
}

// New creates a new Scheduler instance.
func New(cfg *Config, logger *zap.Logger) (*Scheduler, error) {
	// Initialize storage
	store, err := storage.NewBoltStorage(cfg.DBPath)
	if err != nil {
		return nil, err
	}

	// Initialize timing wheel
	wheel := timingwheel.New()

	// Initialize Snowflake ID generator
	snowflake := utils.NewSnowflake(cfg.NodeID)

	// Initialize Kafka producer
	producer := kafka.NewProducer(&kafka.ProducerConfig{
		Brokers:      cfg.KafkaBrokers,
		BatchSize:    100,
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,
	}, logger)

	// Create task channel for executor
	queueSize := cfg.ExecutorQueueSize
	if queueSize <= 0 {
		queueSize = 1000
	}
	taskChan := make(chan []string, queueSize)

	// Initialize ticker
	ticker := NewTicker(wheel, taskChan, logger)

	// Initialize executor
	executor := NewExecutor(
		store,
		producer,
		taskChan,
		&ExecutorConfig{
			Workers:      cfg.ExecutorWorkers,
			MaxRetries:   cfg.MaxRetry,
			RetryBackoff: time.Duration(cfg.RetryBackoffMs) * time.Millisecond,
		},
		logger,
	)

	s := &Scheduler{
		storage:   store,
		wheel:     wheel,
		producer:  producer,
		ticker:    ticker,
		executor:  executor,
		snowflake: snowflake,
		logger:    logger,
		taskChan:  taskChan,
		stopCh:    make(chan struct{}),
	}

	// Initialize Kafka consumer with handler
	s.consumer = kafka.NewConsumer(&kafka.ConsumerConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.DelayTopic,
		GroupID: cfg.ConsumerGroup,
	}, s.handleIncomingMessage, logger)

	return s, nil
}

// Start starts the scheduler.
func (s *Scheduler) Start(ctx context.Context) error {
	s.logger.Info("Starting scheduler")

	// Run recovery
	recovery := storage.NewRecovery(s.storage, s.wheel, s.logger)
	stats, err := recovery.RecoverWithStats()
	if err != nil {
		s.logger.Error("Recovery failed", zap.Error(err))
		return err
	}
	s.logger.Info("Recovery completed",
		zap.Int("recovered", stats.Recovered),
		zap.Int("expired", stats.Expired))

	// Start executor
	s.executor.Start(ctx)

	// Start ticker
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.ticker.Start(ctx)
	}()

	// Start consumer
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.consumer.Start(ctx); err != nil {
			if !errors.Is(err, context.Canceled) {
				s.logger.Error("Consumer error", zap.Error(err))
			}
		}
	}()

	s.logger.Info("Scheduler started")
	return nil
}

// handleIncomingMessage processes messages from the delay topic.
func (s *Scheduler) handleIncomingMessage(ctx context.Context, msg *kafka.IncomingMessage) error {
	// Validate delay
	if msg.DelaySeconds < 0 {
		s.logger.Warn("Received message with negative delay",
			zap.Int64("delaySeconds", msg.DelaySeconds))
		return ErrInvalidDelay
	}

	if msg.DelaySeconds > timingwheel.MaxDelaySeconds {
		s.logger.Warn("Received message with delay exceeding maximum",
			zap.Int64("delaySeconds", msg.DelaySeconds),
			zap.Int64("maxDelay", timingwheel.MaxDelaySeconds))
		return timingwheel.ErrDelayTooLong
	}

	// Generate unique ID
	id := s.snowflake.GenerateString()
	now := time.Now().Unix()

	// Create delayed message
	delayedMsg := &pb.DelayedMessage{
		Id:           id,
		TargetTopic:  msg.TargetTopic,
		Payload:      msg.Payload,
		DelaySeconds: msg.DelaySeconds,
		CreateTime:   now,
		DeliverTime:  now + msg.DelaySeconds,
		OriginalKey:  msg.Key,
		Headers:      msg.Headers,
	}

	// Persist to storage
	if err := s.storage.Put(delayedMsg); err != nil {
		s.logger.Error("Failed to persist message",
			zap.String("id", id),
			zap.Error(err))
		return err
	}

	// Add to timing wheel
	if err := s.wheel.AddTask(id, msg.DelaySeconds); err != nil {
		s.logger.Error("Failed to add task to timing wheel",
			zap.String("id", id),
			zap.Error(err))
		// Try to clean up storage
		_ = s.storage.Delete(id)
		return err
	}

	s.logger.Debug("Message scheduled",
		zap.String("id", id),
		zap.String("targetTopic", msg.TargetTopic),
		zap.Int64("delaySeconds", msg.DelaySeconds))

	return nil
}

// AddMessage manually adds a delayed message (for testing or direct API).
func (s *Scheduler) AddMessage(ctx context.Context, targetTopic string, payload []byte, delaySeconds int64, key string, headers map[string]string) (string, error) {
	msg := &kafka.IncomingMessage{
		TargetTopic:  targetTopic,
		Payload:      payload,
		DelaySeconds: delaySeconds,
		Key:          key,
		Headers:      headers,
	}

	// Use the same handler
	if err := s.handleIncomingMessage(ctx, msg); err != nil {
		return "", err
	}

	// Return the generated ID (need to regenerate since handler generates it)
	// This is a limitation - for direct API, we'd need to refactor
	return "", nil
}

// Stop gracefully stops the scheduler.
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		s.logger.Info("Stopping scheduler")
		close(s.stopCh)

		// Stop components in order
		s.ticker.Stop()
		s.executor.Stop()

		// Close channels
		close(s.taskChan)

		// Wait for goroutines
		s.wg.Wait()

		// Close connections
		if err := s.consumer.Close(); err != nil {
			s.logger.Error("Error closing consumer", zap.Error(err))
		}
		if err := s.producer.Close(); err != nil {
			s.logger.Error("Error closing producer", zap.Error(err))
		}
		if err := s.storage.Close(); err != nil {
			s.logger.Error("Error closing storage", zap.Error(err))
		}

		s.logger.Info("Scheduler stopped")
	})
}

// Stats returns scheduler statistics.
type Stats struct {
	PendingTasks int
	StorageCount int
	ConsumerLag  int64
}

// GetStats returns current scheduler statistics.
func (s *Scheduler) GetStats() (*Stats, error) {
	storageCount, err := s.storage.(*storage.BoltStorage).Count()
	if err != nil {
		return nil, err
	}

	return &Stats{
		PendingTasks: s.wheel.TaskCount(),
		StorageCount: storageCount,
		ConsumerLag:  s.consumer.Lag(),
	}, nil
}
