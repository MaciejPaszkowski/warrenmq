package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the root configuration for the broker.
type Config struct {
	Server     ServerConfig     `yaml:"server"`
	Storage    StorageConfig    `yaml:"storage"`
	Logging    LoggingConfig    `yaml:"logging"`
	Management ManagementConfig `yaml:"management"`
}

type ServerConfig struct {
	AMQPAddr     string        `yaml:"amqp_addr"`
	Heartbeat    time.Duration `yaml:"heartbeat"`
	MaxFrameSize uint32        `yaml:"max_frame_size"`
	Vhost        string        `yaml:"vhost"`
	Username     string        `yaml:"username"`
	Password     string        `yaml:"password"`
}

type StorageConfig struct {
	Path       string `yaml:"path"`
	SyncWrites bool   `yaml:"sync_writes"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type ManagementConfig struct {
	Addr     string `yaml:"addr"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
}

// Default returns a config filled with sensible defaults.
func Default() *Config {
	return &Config{
		Server: ServerConfig{
			AMQPAddr:     "127.0.0.1:5672",
			Heartbeat:    60 * time.Second,
			MaxFrameSize: 131072,
			Vhost:        "/",
			Username:     "guest",
			Password:     "guest",
		},
		Storage: StorageConfig{
			Path: "./data", SyncWrites: true,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
		Management: ManagementConfig{
			Addr: "127.0.0.1:15672", Username: "guest", Password: "guest",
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
