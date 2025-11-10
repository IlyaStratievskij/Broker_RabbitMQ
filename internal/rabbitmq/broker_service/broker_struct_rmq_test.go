package broker_service_test

import (
	"context"
	"testing"
	"time"

	"broker_client/internal/rabbitmq/broker_service"
	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestPopulateServiceEvents(t *testing.T) {
	cfg := &models.Config{
		EventTypes: map[string]models.EventType{
			"event.publish":   {Queue: "queue_pub", DeadToQueue: "dead_pub"},
			"event.subscribe": {Queue: "queue_sub", DeadToQueue: "dead_sub"},
		},
		Services: map[string]models.ServiceSpec{
			"test-service": {
				Publishes:  []string{"event.publish"},
				Subscribes: []string{"event.subscribe"},
			},
		},
	}

	client := &broker_service.RabbitMQClient{
		Models:          cfg,
		EventsPublish:   make(map[string]models.EventType),
		EventsSubscribe: make(map[string]models.EventType),
	}

	err := client.PopulateServiceEvents("test-service")
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if len(client.EventsPublish) != 1 {
		t.Errorf("expected 1 publish event, got %d", len(client.EventsPublish))
	}

	if len(client.EventsSubscribe) != 1 {
		t.Errorf("expected 1 subscribe event, got %d", len(client.EventsSubscribe))
	}

	// проверяем поведение при неизвестном сервисе
	err = client.PopulateServiceEvents("unknown-service")
	if err == nil {
		t.Fatal("expected error for unknown service, got nil")
	}
}

func TestClose(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var nil_client *broker_service.RabbitMQClient
		if err := nil_client.Close(context.Background(), 10*time.Second); err != nil {
			t.Fatalf("expected nil error, got: %v", err)
		}
	})

	t.Run("nil connection", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{Conn: nil}
		if err := client.Close(context.Background(), 10*time.Second); err != nil {
			t.Fatalf("expected nil error, got: %v", err)
		}
	})

	t.Run("connection close success", func(t *testing.T) {
		mockConn := &mocks.MockAMQPConnection{Err: nil}
		client := &broker_service.RabbitMQClient{Conn: mockConn}

		if err := client.Close(context.Background(), 10*time.Second); err != nil {
			t.Fatalf("expected nil error, got: %v", err)
		}
	})
}

func TestCloseRabbitMQClient(t *testing.T) {
	t.Run("normal close with context", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{}
		ctx := context.Background()

		start := time.Now()
		err := client.Close(ctx, 10*time.Second)
		if err != nil {
			t.Fatalf("expected nil error, got: %v", err)
		}
		if time.Since(start) > 50*time.Millisecond {
			t.Error("CloseRabbitMQClient took too long")
		}
	})

	t.Run("nil client safe", func(t *testing.T) {
		var nil_client *broker_service.RabbitMQClient
		ctx := context.Background()

		err := nil_client.Close(ctx, time.Millisecond)
		if err != nil {
			t.Fatalf("expected nil error for nil client, got: %v", err)
		}
	})
}

func TestNewRabbitMQClientInternal(t *testing.T) {
	cfg := &models.Config{}
	client := broker_service.NewRabbitMQClientInternal(nil, cfg)

	if client.Conn != nil {
		t.Error("Conn should be nil")
	}

	if client.Models != cfg {
		t.Error("Models not assigned correctly")
	}

	if client.ShutdownContext() == nil {
		t.Error("expected shutdownCtx to be initialized")
	}

	// Проверяем, что контекст не отменён изначально
	select {
	case <-client.ShutdownContext().Done():
		t.Error("shutdownCtx should not be cancelled initially")
	default:
		// OK
	}

	// Cleanup
	if client.ShutdownContext() != nil {
		// Получаем cancel функцию через рефлексию или просто проверяем что контекст работает
		ctx := client.ShutdownContext()
		if ctx.Err() != nil {
			t.Error("shutdown context should not be cancelled initially")
		}
	}
}

func TestSetShuttingDown(t *testing.T) {
	t.Run("set shutting down to true", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{}

		client.SetShuttingDown(true)

		if !client.IsShuttingDown() {
			t.Error("expected shuttingDown to be true")
		}
	})
}

func TestAMQPHelpers(t *testing.T) {
	t.Run("ConsumeFunc", func(t *testing.T) {
		mockCh := &mocks.MockAMQPChannel{}

		// Тестируем ConsumeFunc
		consumeFunc := broker_service.ConsumeFunc(mockCh)

		// Проверяем, что функция возвращена
		if consumeFunc == nil {
			t.Fatal("ConsumeFunc should not return nil")
		}

		// Тестируем вызов функции
		msgs, err := consumeFunc("test_queue", "test_consumer", false, false, false, false, nil)
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}

		if msgs == nil {
			t.Fatal("expected messages channel, got nil")
		}
	})

	t.Run("PublishFunc", func(t *testing.T) {
		mockCh := &mocks.MockAMQPChannel{}

		// Тестируем PublishFunc
		publishFunc := broker_service.PublishFunc(mockCh)

		// Проверяем, что функция возвращена
		if publishFunc == nil {
			t.Fatal("PublishFunc should not return nil")
		}

		// Тестируем вызов функции
		ctx := context.Background()
		err := publishFunc(ctx, "test_exchange", "test_key", false, false, amqp.Publishing{
			Body: []byte("test message"),
		})
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}

		// Проверяем, что сообщение было записано
		if len(mockCh.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(mockCh.Publishes))
		}
	})

	t.Run("QosFunc", func(t *testing.T) {
		mockCh := &mocks.MockAMQPChannel{}

		// Тестируем QosFunc
		qosFunc := broker_service.QosFunc(mockCh)

		// Проверяем, что функция возвращена
		if qosFunc == nil {
			t.Fatal("QosFunc should not return nil")
		}

		// Тестируем вызов функции
		err := qosFunc(10, 0, false)
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
	})
}
