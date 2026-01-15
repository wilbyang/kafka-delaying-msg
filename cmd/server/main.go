package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"delaying-msg-go/config"
	"delaying-msg-go/internal/scheduler"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func main() {
	// Parse command line flags
	configPath := flag.String("config", "config.yaml", "Path to configuration file")
	flag.Parse()

	// Initialize logger
	logger := initLogger("info")
	defer logger.Sync()

	// Load configuration
	var cfg *config.Config
	var err error

	if _, err := os.Stat(*configPath); err == nil {
		cfg, err = config.Load(*configPath)
		if err != nil {
			logger.Fatal("Failed to load configuration", zap.Error(err))
		}
		logger.Info("Configuration loaded", zap.String("path", *configPath))
	} else {
		logger.Info("Configuration file not found, using defaults", zap.String("path", *configPath))
		cfg = config.Default()
	}

	// Reinitialize logger with configured level
	logger = initLogger(cfg.Logging.Level)
	defer logger.Sync()

	// Create scheduler
	sched, err := scheduler.New(&scheduler.Config{
		DBPath:            cfg.Storage.DBPath,
		KafkaBrokers:      cfg.Kafka.Brokers,
		DelayTopic:        cfg.Kafka.DelayTopic,
		ConsumerGroup:     cfg.Kafka.ConsumerGroup,
		ExecutorWorkers:   cfg.Scheduler.ExecutorWorkers,
		ExecutorQueueSize: cfg.Scheduler.ExecutorQueueSize,
		MaxRetry:          cfg.Scheduler.MaxRetry,
		RetryBackoffMs:    cfg.Scheduler.RetryBackoffMs,
		NodeID:            cfg.Scheduler.NodeID,
	}, logger)
	if err != nil {
		logger.Fatal("Failed to create scheduler", zap.Error(err))
	}

	// Setup context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start scheduler
	if err := sched.Start(ctx); err != nil {
		logger.Fatal("Failed to start scheduler", zap.Error(err))
	}

	logger.Info("Delayed message service started",
		zap.Strings("brokers", cfg.Kafka.Brokers),
		zap.String("delayTopic", cfg.Kafka.DelayTopic),
		zap.String("consumerGroup", cfg.Kafka.ConsumerGroup))

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	logger.Info("Received signal, shutting down", zap.String("signal", sig.String()))

	// Cancel context and stop scheduler
	cancel()
	sched.Stop()

	logger.Info("Delayed message service stopped")
}

func initLogger(level string) *zap.Logger {
	var zapLevel zapcore.Level
	switch level {
	case "debug":
		zapLevel = zapcore.DebugLevel
	case "info":
		zapLevel = zapcore.InfoLevel
	case "warn":
		zapLevel = zapcore.WarnLevel
	case "error":
		zapLevel = zapcore.ErrorLevel
	default:
		zapLevel = zapcore.InfoLevel
	}

	config := zap.Config{
		Level:       zap.NewAtomicLevelAt(zapLevel),
		Development: false,
		Encoding:    "console",
		EncoderConfig: zapcore.EncoderConfig{
			TimeKey:        "ts",
			LevelKey:       "level",
			NameKey:        "logger",
			CallerKey:      "caller",
			MessageKey:     "msg",
			StacktraceKey:  "stacktrace",
			LineEnding:     zapcore.DefaultLineEnding,
			EncodeLevel:    zapcore.CapitalColorLevelEncoder,
			EncodeTime:     zapcore.ISO8601TimeEncoder,
			EncodeDuration: zapcore.SecondsDurationEncoder,
			EncodeCaller:   zapcore.ShortCallerEncoder,
		},
		OutputPaths:      []string{"stdout"},
		ErrorOutputPaths: []string{"stderr"},
	}

	logger, err := config.Build()
	if err != nil {
		panic(err)
	}

	return logger
}
