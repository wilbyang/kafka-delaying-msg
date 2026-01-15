package kafka

import (
	"context"
	"encoding/json"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// Consumer wraps Kafka reader for consuming messages.
type Consumer struct {
	reader  *kafka.Reader
	logger  *zap.Logger
	handler MessageHandler
}

// ConsumerConfig holds consumer configuration.
type ConsumerConfig struct {
	Brokers       []string
	Topic         string
	GroupID       string
	MinBytes      int
	MaxBytes      int
	CommitTimeout time.Duration
}

// IncomingMessage represents a message received from Kafka delay topic.
type IncomingMessage struct {
	TargetTopic  string            `json:"target_topic"`
	Payload      []byte            `json:"payload"`
	DelaySeconds int64             `json:"delay_seconds"`
	Key          string            `json:"key,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
}

// MessageHandler is called when a message is received.
type MessageHandler func(ctx context.Context, msg *IncomingMessage) error

// NewConsumer creates a new Kafka consumer.
func NewConsumer(cfg *ConsumerConfig, handler MessageHandler, logger *zap.Logger) *Consumer {
	minBytes := cfg.MinBytes
	if minBytes <= 0 {
		minBytes = 10e3 // 10KB
	}

	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = 10e6 // 10MB
	}

	commitTimeout := cfg.CommitTimeout
	if commitTimeout <= 0 {
		commitTimeout = 5 * time.Second
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       minBytes,
		MaxBytes:       maxBytes,
		CommitInterval: 0, // Manual commit
	})

	return &Consumer{
		reader:  reader,
		logger:  logger,
		handler: handler,
	}
}

// Start begins consuming messages in a blocking loop.
func (c *Consumer) Start(ctx context.Context) error {
	c.logger.Info("Starting Kafka consumer",
		zap.String("topic", c.reader.Config().Topic),
		zap.String("groupID", c.reader.Config().GroupID))

	for {
		select {
		case <-ctx.Done():
			c.logger.Info("Consumer context cancelled, stopping")
			return ctx.Err()
		default:
		}

		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.logger.Error("Failed to fetch message", zap.Error(err))
			continue
		}

		// Parse incoming message
		inMsg, err := c.parseMessage(&msg)
		if err != nil {
			c.logger.Error("Failed to parse message",
				zap.Error(err),
				zap.Int64("offset", msg.Offset))
			// Commit anyway to avoid getting stuck on bad messages
			if err := c.reader.CommitMessages(ctx, msg); err != nil {
				c.logger.Error("Failed to commit message", zap.Error(err))
			}
			continue
		}

		// Call handler
		if err := c.handler(ctx, inMsg); err != nil {
			c.logger.Error("Handler failed to process message",
				zap.Error(err),
				zap.String("targetTopic", inMsg.TargetTopic),
				zap.Int64("delaySeconds", inMsg.DelaySeconds))
			// Don't commit on handler error - message will be redelivered
			continue
		}

		// Commit message after successful handling
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("Failed to commit message after processing", zap.Error(err))
		}
	}
}

// parseMessage parses a Kafka message into IncomingMessage.
func (c *Consumer) parseMessage(msg *kafka.Message) (*IncomingMessage, error) {
	var inMsg IncomingMessage

	if err := json.Unmarshal(msg.Value, &inMsg); err != nil {
		return nil, err
	}

	// Extract headers from Kafka message if not in payload
	if inMsg.Headers == nil && len(msg.Headers) > 0 {
		inMsg.Headers = make(map[string]string)
		for _, h := range msg.Headers {
			inMsg.Headers[h.Key] = string(h.Value)
		}
	}

	// Use Kafka message key if not specified
	if inMsg.Key == "" && len(msg.Key) > 0 {
		inMsg.Key = string(msg.Key)
	}

	return &inMsg, nil
}

// Close closes the consumer.
func (c *Consumer) Close() error {
	return c.reader.Close()
}

// Stats returns reader statistics.
func (c *Consumer) Stats() kafka.ReaderStats {
	return c.reader.Stats()
}

// Lag returns the current consumer lag.
func (c *Consumer) Lag() int64 {
	return c.reader.Stats().Lag
}
