package broker_service

import (
	"errors"
	"testing"

	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"
)

func TestInitializeQueue(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		err := initializeQueue(nil, &mocks.MockAMQPChannel{}, "q1")
		if err == nil || err.Error() != "client is nil" {
			t.Fatalf("expected client is nil, got: %v", err)
		}
	})

	t.Run("nil channel", func(t *testing.T) {
		client := &RabbitMQClient{}
		err := initializeQueue(client, nil, "q1")
		if err == nil || err.Error() != "channel is nil" {
			t.Fatalf("expected channel is nil, got: %v", err)
		}
	})

	t.Run("queue not found", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{Queues: map[string]models.QueueSpec{}},
		}
		ch := &mocks.MockAMQPChannel{}
		err := initializeQueue(client, ch, "missing")
		if err == nil || err.Error() != "queue 'missing' not found in configuration" {
			t.Fatalf("expected queue not found, got: %v", err)
		}
	})

	t.Run("QueueDeclare fails", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q1": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{QueueDeclareError: errors.New("declare failed")}
		err := initializeQueue(client, ch, "q1")
		if err == nil || err.Error() != "failed to declare queue: declare failed" {
			t.Fatalf("expected declare failed, got: %v", err)
		}
	})

	t.Run("QueueBind fails", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q1": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{QueueBindError: errors.New("bind failed")}
		err := initializeQueue(client, ch, "q1")
		if err == nil || err.Error() != "failed to bind queue to exchange: bind failed" {
			t.Fatalf("expected bind failed, got: %v", err)
		}
	})

	t.Run("success with full args", func(t *testing.T) {
		ttl := int64(5000)
		max_len := int64(1000)
		durable := false
		exclusive := true
		auto_delete := true

		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q1": {
						Exchange:              "ex",
						RoutingKey:            "rk",
						XMessageTTLMs:         &ttl,
						XMaxLengthBytes:       &max_len,
						XDeadLetterExchange:   "dlx",
						XDeadLetterRoutingKey: "dlrk",
						Durable:               &durable,
						Exclusive:             &exclusive,
						AutoDelete:            &auto_delete,
					},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		err := initializeQueue(client, ch, "q1")
		if err != nil {
			t.Fatalf("expected no error, got: %v", err)
		}
		if !ch.QueueDeclareCalled || !ch.QueueBindCalled {
			t.Fatal("expected QueueDeclare and QueueBind to be called")
		}
	})
}

func TestInitializeServiceQueues(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var client *RabbitMQClient
		err := client.InitializeServiceQueues(map[string]models.QueueSpec{})
		if err == nil || err.Error() != "connection is not initialized" {
			t.Fatalf("expected connection is not initialized, got %v", err)
		}
	})

	t.Run("nil connection", func(t *testing.T) {
		client := &RabbitMQClient{}
		err := client.InitializeServiceQueues(map[string]models.QueueSpec{})
		if err == nil || err.Error() != "connection is not initialized" {
			t.Fatalf("expected connection is not initialized, got %v", err)
		}
	})

	t.Run("channel creation fails", func(t *testing.T) {
		conn := &mocks.MockAMQPConnection{Err: errors.New("ch fail")}
		client := &RabbitMQClient{Conn: conn}
		err := client.InitializeServiceQueues(map[string]models.QueueSpec{})
		if err == nil || err.Error() != "failed to create channel: ch fail" {
			t.Fatalf("expected channel fail, got %v", err)
		}
	})

	t.Run("initializeQueue fails", func(t *testing.T) {
		conn := &mocks.MockAMQPConnection{Ch: &mocks.MockAMQPChannel{QueueDeclareError: errors.New("declare fail")}}
		client := &RabbitMQClient{
			Conn: conn,
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{"q1": {Exchange: "ex", RoutingKey: "rk"}},
			},
		}
		err := client.InitializeServiceQueues(map[string]models.QueueSpec{"q1": {Exchange: "ex", RoutingKey: "rk"}})
		if err == nil || err.Error() != "failed to initialize queue 'q1': failed to declare queue: declare fail" {
			t.Fatalf("expected initializeQueue error, got %v", err)
		}
	})

	t.Run("success", func(t *testing.T) {
		conn := &mocks.MockAMQPConnection{Ch: &mocks.MockAMQPChannel{}}
		client := &RabbitMQClient{
			Conn: conn,
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q1": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		err := client.InitializeServiceQueues(map[string]models.QueueSpec{
			"q1": {Exchange: "ex", RoutingKey: "rk"},
		})
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}
	})
}
