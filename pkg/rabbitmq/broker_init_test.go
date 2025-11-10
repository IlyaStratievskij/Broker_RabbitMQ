package broker_rmq

import (
	"errors"
	"fmt"
	"testing"

	"broker_client/internal/rabbitmq/broker_service"
	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"
)

// Тесты
func TestNewRabbitMQClient(t *testing.T) {
	orig_load := loadConfigFunc
	orig_dial := newAMQPConnectionDial
	orig_internal := newRabbitMQClientInternal
	defer func() {
		loadConfigFunc = orig_load
		newAMQPConnectionDial = orig_dial
		newRabbitMQClientInternal = orig_internal
	}()

	t.Run("error: LoadConfig fails", func(t *testing.T) {
		loadConfigFunc = func(_ string) (*models.Config, error) {
			return nil, errors.New("load fail")
		}
		_, err := NewRabbitMQClient("svc", "amqp://test")
		if err == nil || err.Error() != "load broker config failed: load fail" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("error: service not found", func(t *testing.T) {
		loadConfigFunc = func(_ string) (*models.Config, error) {
			return &models.Config{
				Services: map[string]models.ServiceSpec{},
			}, nil
		}
		_, err := NewRabbitMQClient("unkown", "amqp://test")
		if err == nil || err.Error() != "service 'unkown' not found in configuration" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("error: NewAMQPConnectionDial fails", func(t *testing.T) {
		loadConfigFunc = func(_ string) (*models.Config, error) {
			return &models.Config{
				Services: map[string]models.ServiceSpec{"svc": {}},
			}, nil
		}
		newAMQPConnectionDial = func(_ string) (domain.IAMQPConnection, error) {
			return nil, errors.New("dial fail")
		}
		_, err := NewRabbitMQClient("svc", "amqp://test")
		if err == nil || err.Error() != "rabbitmq dial failed: dial fail" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("error: PopulateserviceEvents returns error", func(t *testing.T) {
		cfg := &models.Config{
			Services: map[string]models.ServiceSpec{"svc": {}},
		}
		loadConfigFunc = func(_ string) (*models.Config, error) {
			return cfg, nil
		}
		newAMQPConnectionDial = func(_ string) (domain.IAMQPConnection, error) {
			return &mocks.MockAMQPConnection{}, nil
		}
		newRabbitMQClientInternal = func(conn domain.IAMQPConnection, cfg *models.Config) *broker_service.RabbitMQClient {
			return &broker_service.RabbitMQClient{
				Conn: conn,
				Models: &models.Config{
					Services: map[string]models.ServiceSpec{},
				},
			}
		}
		_, err := NewRabbitMQClient("svc", "amqp://ok")
		if err == nil || !contains(err.Error(), "failed to read events") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("error: InitializeServiceExchanges returns error", func(t *testing.T) {
		cfg := &models.Config{
			Services:  map[string]models.ServiceSpec{"svc": {}},
			Exchanges: map[string]models.ExchangeSpec{"ex": {Type: "direct"}},
		}
		loadConfigFunc = func(_ string) (*models.Config, error) { return cfg, nil }
		newAMQPConnectionDial = func(_ string) (domain.IAMQPConnection, error) {
			return &mocks.MockAMQPConnection{
				Ch: &mocks.MockAMQPChannel{
					ExchangeDeclareError: fmt.Errorf("declare failed"),
				},
			}, nil
		}
		newRabbitMQClientInternal = func(conn domain.IAMQPConnection, cfg *models.Config) *broker_service.RabbitMQClient {
			return &broker_service.RabbitMQClient{Conn: conn, Models: cfg}
		}
		_, err := NewRabbitMQClient("svc", "amqp://ok")
		if err == nil || !contains(err.Error(), "exchanges error") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("error: InitializeServiceQueue returns error", func(t *testing.T) {
		cfg := &models.Config{
			Services: map[string]models.ServiceSpec{"svc": {}},
			Queues:   map[string]models.QueueSpec{"q": {Exchange: "ex", RoutingKey: "rk"}},
		}
		loadConfigFunc = func(_ string) (*models.Config, error) { return cfg, nil }
		newAMQPConnectionDial = func(_ string) (domain.IAMQPConnection, error) {
			return &mocks.MockAMQPConnection{
				Ch: &mocks.MockAMQPChannel{
					QueueDeclareError: fmt.Errorf("bind failed"),
				},
			}, nil
		}
		newRabbitMQClientInternal = func(conn domain.IAMQPConnection, model *models.Config) *broker_service.RabbitMQClient {
			return &broker_service.RabbitMQClient{Conn: conn, Models: model}
		}
		_, err := NewRabbitMQClient("svc", "amqp://ok")
		if err == nil || !contains(err.Error(), "queues error") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("success: all ok", func(t *testing.T) {
		cfg := &models.Config{
			Services:  map[string]models.ServiceSpec{"svc": {}},
			Exchanges: map[string]models.ExchangeSpec{"ex": {Type: "direct"}},
			Queues:    map[string]models.QueueSpec{"q": {Exchange: "ex", RoutingKey: "rk"}},
		}
		loadConfigFunc = func(_ string) (*models.Config, error) { return cfg, nil }
		newAMQPConnectionDial = func(_ string) (domain.IAMQPConnection, error) {
			return &mocks.MockAMQPConnection{Ch: &mocks.MockAMQPChannel{}}, nil
		}
		newRabbitMQClientInternal = func(conn domain.IAMQPConnection, model *models.Config) *broker_service.RabbitMQClient {
			return &broker_service.RabbitMQClient{Conn: conn, Models: model}
		}
		c, err := NewRabbitMQClient("svc", "amqp://ok")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if c == nil {
			t.Fatal("expected non-nil client")
		}
	})
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (len(s) > 0 && (s == substr || (len(s) > len(substr) && (contains(s[1:], substr) || s[:len(substr)] == substr))))
}
