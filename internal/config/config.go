package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root configuration for the broker.
type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Storage   StorageConfig   `yaml:"storage"`
	Logging   LoggingConfig   `yaml:"logging"`
	Management ManagementConfig `yaml:"management"`
}

type ServerConfig struct {
	AMQPAddr      string        `yaml:"amqp_addr"`
	Heartbeat     time.Duration `yaml:"heartbeat"`
	MaxFrameSize  uint32        `yaml:"max_frame_size"`
	Vhost         string        `yaml:"vhost"`
	Username      string        `yaml:"username"`
	Password      string        `yaml:"password"`
}

type StorageConfig struct {
	Path         string        `yaml:"path"`
	SyncInterval time.Duration `yaml:"sync_interval"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type ManagementConfig struct {
	Addr string `yaml:"addr"`
}

// Default returns a config filled with sensible defaults.
func Default() *Config {
	return &Config{
		Server: ServerConfig{
			AMQPAddr:     "0.0.0.0:5672",
			Heartbeat:    60 * time.Second,
			MaxFrameSize: 131072,
			Vhost:        "/",
			Username:     "guest",
			Password:     "guest",
		},
		Storage: StorageConfig{
			Path:         "./data",
			SyncInterval: 10 * time.Millisecond,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
		Management: ManagementConfig{
			Addr: "0.0.0.0:15672",
		},
	}
}

// Load reads a YAML config file at path. If the file does not exist,
// defaults are returned.
func Load(path string) (*Config, error) {
	cfg := Default()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return cfg, nil
		}
		return nil, err
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}
