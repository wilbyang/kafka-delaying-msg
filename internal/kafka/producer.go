package kafka

import (
	"context"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// Producer wraps Kafka writer for producing messages.
type Producer struct {
	writer *kafka.Writer
	logger *zap.Logger
}

// ProducerConfig holds producer configuration.
type ProducerConfig struct {
	Brokers      []string
	BatchSize    int
	BatchTimeout time.Duration
	Async        bool
}

// NewProducer creates a new Kafka producer.
func NewProducer(cfg *ProducerConfig, logger *zap.Logger) *Producer {
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}

	batchTimeout := cfg.BatchTimeout
	if batchTimeout <= 0 {
		batchTimeout = 10 * time.Millisecond
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		BatchSize:    batchSize,
		BatchTimeout: batchTimeout,
		Async:        cfg.Async,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireAll,
		MaxAttempts:  3,
	}

	return &Producer{
		writer: writer,
		logger: logger,
	}
}

// SendMessage sends a message to the specified topic.
func (p *Producer) SendMessage(ctx context.Context, topic string, key []byte, value []byte, headers map[string]string) error {
	msg := kafka.Message{
		Topic: topic,
		Key:   key,
		Value: value,
	}

	// Convert headers
	if len(headers) > 0 {
		msg.Headers = make([]kafka.Header, 0, len(headers))
		for k, v := range headers {
			msg.Headers = append(msg.Headers, kafka.Header{
				Key:   k,
				Value: []byte(v),
			})
		}
	}

	err := p.writer.WriteMessages(ctx, msg)
	if err != nil {
		p.logger.Error("Failed to send message to Kafka",
			zap.String("topic", topic),
			zap.Error(err))
		return err
	}

	p.logger.Debug("Message sent to Kafka",
		zap.String("topic", topic),
		zap.Int("valueSize", len(value)))

	return nil
}

// SendMessageWithRetry sends a message with retry logic.
func (p *Producer) SendMessageWithRetry(ctx context.Context, topic string, key []byte, value []byte, headers map[string]string, maxRetries int, retryBackoff time.Duration) error {
	var lastErr error

	for i := 0; i < maxRetries; i++ {
		if err := p.SendMessage(ctx, topic, key, value, headers); err != nil {
			lastErr = err
			p.logger.Warn("Send message failed, retrying",
				zap.String("topic", topic),
				zap.Int("attempt", i+1),
				zap.Int("maxRetries", maxRetries),
				zap.Error(err))

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryBackoff * time.Duration(i+1)):
				continue
			}
		}
		return nil
	}

	return lastErr
}

// Close closes the producer.
func (p *Producer) Close() error {
	return p.writer.Close()
}

// Stats returns writer statistics.
func (p *Producer) Stats() kafka.WriterStats {
	return p.writer.Stats()
}
