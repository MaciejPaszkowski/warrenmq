package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCredentialFilesOverrideInlineAndRemoveOneNewline(t *testing.T) {
	dir := t.TempDir()
	username := filepath.Join(dir, "username")
	password := filepath.Join(dir, "password")
	if err := os.WriteFile(username, []byte("service-user\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(password, []byte("secret\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	configPath := filepath.Join(dir, "config.yaml")
	configBody := "server:\n  username: inline\n  password: inline\n  username_file: " + username + "\n  password_file: " + password + "\n"
	if err := os.WriteFile(configPath, []byte(configBody), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.Username != "service-user" {
		t.Fatalf("username = %q", cfg.Server.Username)
	}
	if cfg.Server.Password != "secret\n" {
		t.Fatalf("password = %q; expected only final newline removed", cfg.Server.Password)
	}
}
