package broker_service

import (
	"errors"
	"testing"

	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"
)

func TestInitializeExchange(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		err := initializeExchange(nil, &mocks.MockAMQPChannel{}, "ex1")
		if err == nil || err.Error() != "client is nil" {
			t.Fatalf("expected client is nil error, got: %v", err)
		}
	})

	t.Run("nil channel", func(t *testing.T) {
		client := &RabbitMQClient{}
		err := initializeExchange(client, nil, "ex1")
		if err == nil || err.Error() != "channel is nil" {
			t.Fatalf("expected channel is nil error, got: %v", err)
		}
	})

	t.Run("exchange not found", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Exchanges: map[string]models.ExchangeSpec{},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		err := initializeExchange(client, ch, "missing")
		if err == nil || err.Error() != "exchange 'missing' not found in configuration" {
			t.Fatalf("expected exchange not found error, got: %v", err)
		}
	})

	t.Run("echange declare fails", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Exchanges: map[string]models.ExchangeSpec{
					"ex1": {Type: "topic", Description: "test"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{ExchangeDeclareError: errors.New("declare failed")}
		err := initializeExchange(client, ch, "ex1")
		if err == nil || err.Error() != "failed to declare exchange: declare failed" {
			t.Fatalf("expected declare failed, got: %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Exchanges: map[string]models.ExchangeSpec{
					"ex1": {Type: "direct", Description: "test"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		err := initializeExchange(client, ch, "ex1")
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
		if !ch.ExchangeDeclareCalled {
			t.Fatal("expected ExchangeDeclare to be called")
		}
	})
}

func TestInitializeServiceExchanges(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var client *RabbitMQClient
		err := client.InitializeServiceExchanges(map[string]models.ExchangeSpec{})
		if err == nil || err.Error() != "connection is not initialized" {
			t.Fatalf("expected client is not initialized, got: %v", err)
		}
	})

	t.Run("nil connection", func(t *testing.T) {
		client := &RabbitMQClient{}
		err := client.InitializeServiceExchanges(map[string]models.ExchangeSpec{})
		if err == nil || err.Error() != "connection is not initialized" {
			t.Fatalf("expected channel is nil error, got: %v", err)
		}
	})

	t.Run("channel creation failes", func(t *testing.T) {
		mock_ch := &mocks.MockAMQPConnection{Err: errors.New("chan fail")}
		client := &RabbitMQClient{Conn: mock_ch}
		err := client.InitializeServiceExchanges(map[string]models.ExchangeSpec{})
		if err == nil || err.Error() != "failed to create channel: chan fail" {
			t.Fatalf("expected failed to create channel, got: %v", err)
		}
	})

	t.Run("initialize exchange fails", func(t *testing.T) {
		exchanges := map[string]models.ExchangeSpec{"bad": {Type: "topic"}}
		mock_ch := &mocks.MockAMQPChannel{ExchangeDeclareError: errors.New("declare failed")}
		mock_conn := &mocks.MockAMQPConnection{
			Ch: mock_ch,
		}
		client := RabbitMQClient{
			Conn: mock_conn,
			Models: &models.Config{
				Exchanges: exchanges,
			},
		}

		err := client.InitializeServiceExchanges(exchanges)
		if err == nil || err.Error() != "failed to initialize exchange 'bad': failed to declare exchange: declare failed" {
			t.Fatalf("expected initialize error, got: %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		exchanges := map[string]models.ExchangeSpec{
			"ex1": {Type: "direct", Description: "test"},
		}
		mock_ch := &mocks.MockAMQPChannel{}
		mock_conn := &mocks.MockAMQPConnection{Ch: mock_ch}
		client := RabbitMQClient{
			Conn: mock_conn,
			Models: &models.Config{
				Exchanges: exchanges,
			},
		}

		err := client.InitializeServiceExchanges(exchanges)
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
		if !mock_ch.ExchangeDeclareCalled {
			t.Fatal("expected ExchangeDeclare to be called")
		}
	})
}
