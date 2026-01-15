package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

// Config holds the application configuration.
type Config struct {
	Storage   StorageConfig   `yaml:"storage"`
	Kafka     KafkaConfig     `yaml:"kafka"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Logging   LoggingConfig   `yaml:"logging"`
}

// StorageConfig holds BoltDB configuration.
type StorageConfig struct {
	DBPath string `yaml:"db_path"`
}

// KafkaConfig holds Kafka configuration.
type KafkaConfig struct {
	Brokers       []string `yaml:"brokers"`
	DelayTopic    string   `yaml:"delay_topic"`
	ConsumerGroup string   `yaml:"consumer_group"`
}

// SchedulerConfig holds scheduler configuration.
type SchedulerConfig struct {
	ExecutorWorkers   int   `yaml:"executor_workers"`
	ExecutorQueueSize int   `yaml:"executor_queue_size"`
	MaxRetry          int   `yaml:"max_retry"`
	RetryBackoffMs    int   `yaml:"retry_backoff_ms"`
	NodeID            int64 `yaml:"node_id"`
}

// LoggingConfig holds logging configuration.
type LoggingConfig struct {
	Level string `yaml:"level"`
}

// Load reads configuration from a YAML file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	// Set defaults
	cfg.setDefaults()

	return &cfg, nil
}

// setDefaults sets default values for unspecified fields.
func (c *Config) setDefaults() {
	if c.Storage.DBPath == "" {
		c.Storage.DBPath = "./data/delayed.db"
	}

	if len(c.Kafka.Brokers) == 0 {
		c.Kafka.Brokers = []string{"localhost:9092"}
	}

	if c.Kafka.DelayTopic == "" {
		c.Kafka.DelayTopic = "delayed-messages"
	}

	if c.Kafka.ConsumerGroup == "" {
		c.Kafka.ConsumerGroup = "delayed-msg-group"
	}

	if c.Scheduler.ExecutorWorkers <= 0 {
		c.Scheduler.ExecutorWorkers = 10
	}

	if c.Scheduler.ExecutorQueueSize <= 0 {
		c.Scheduler.ExecutorQueueSize = 1000
	}

	if c.Scheduler.MaxRetry <= 0 {
		c.Scheduler.MaxRetry = 3
	}

	if c.Scheduler.RetryBackoffMs <= 0 {
		c.Scheduler.RetryBackoffMs = 1000
	}

	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
}

// Default returns a configuration with default values.
func Default() *Config {
	cfg := &Config{}
	cfg.setDefaults()
	return cfg
}
