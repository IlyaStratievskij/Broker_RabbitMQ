package config_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"broker_client/internal/rabbitmq/config"
	"broker_client/internal/rabbitmq/models"
)

func TestLoadConfig(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		tmp_dir := t.TempDir()
		config_path := filepath.Join(tmp_dir, "config.json")

		expected := models.Config{
			Title:   "TestConfig",
			Version: "2.0",
			Format:  "json",
			Exchanges: map[string]models.ExchangeSpec{
				"exchange1": {Type: "direct", Description: "test exchange"},
			},
			Queues: map[string]models.QueueSpec{
				"queue1": {Exchange: "exchange1", RoutingKey: "key1"},
			},
			EventTypes: map[string]models.EventType{
				"event1": {Queue: "queue1", DeadToQueue: "dead_queue"},
			},
			Services: map[string]models.ServiceSpec{
				"service1": {Publishes: []string{"publishes1"}},
			},
		}

		data, err := json.Marshal(expected)
		if err != nil {
			t.Fatalf("failed to marshal test config: %v", err)
		}

		if err := os.WriteFile(config_path, data, 0o644); err != nil {
			t.Fatalf("failed to write temp config: %v", err)
		}

		cfg, err := config.LoadConfig(config_path)
		if err != nil {
			t.Fatalf("LoadConfig() error = %v", err)
		}

		if cfg.Title != expected.Title || cfg.Version != expected.Version || cfg.Format != expected.Format {
			t.Errorf("unexpected basic fields: got %+v, want %+v", cfg, expected)
		}

		if cfg.Exchanges["exchange1"].Description != expected.Exchanges["exchange1"].Description {
			t.Errorf("unexpected exchange: got %+v, want %+v", cfg.Exchanges["exchange1"], expected.Exchanges["exchange1"])
		}

		if cfg.Queues["queue1"].Exchange != expected.Queues["queue1"].Exchange {
			t.Errorf("unexpected queues: got %+v, want %+v", cfg.Queues["queue1"], expected.Queues["queue1"])
		}

		if cfg.Services["service1"].Publishes[0] != expected.Services["service1"].Publishes[0] {
			t.Errorf("unexpected services: got %+v, want %+v", cfg.Services, expected.Services)
		}
	})

	t.Run("file not found", func(t *testing.T) {
		_, err := config.LoadConfig("no_such_file.json")
		if err == nil {
			t.Fatal("expected error for missing file, got nil")
		}
	})

	t.Run("invalid JSON", func(t *testing.T) {
		tmp_dir := t.TempDir()
		config_path := filepath.Join(tmp_dir, "invalid.json")

		if err := os.WriteFile(config_path, []byte(`{invalid json}`), 0o644); err != nil {
			t.Fatalf("failed to write invalid json: %v", err)
		}

		_, err := config.LoadConfig(config_path)
		if err == nil {
			t.Fatal("expected JSON unmarshal error, got nil")
		}
	})
}
