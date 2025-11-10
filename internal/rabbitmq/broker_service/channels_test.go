package broker_service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRabbitMQConsumeChannel_Close(t *testing.T) {
	t.Run("nil channel", func(t *testing.T) {
		var nil_consume *RabbitMQConsumeChannel
		if err := nil_consume.Close(); err != nil {
			t.Fatalf("Expected nil error for nil consume channel, got: %v", err)
		}
	})

	t.Run("nil ch field", func(t *testing.T) {
		c1 := &RabbitMQConsumeChannel{Ch: nil}
		if err := c1.Close(); err != nil {
			t.Fatalf("expected nil error for nil channel consume, got: %v", err)
		}
	})

	t.Run("successful close", func(t *testing.T) {
		mock_ch_consume := &mocks.MockAMQPChannel{}
		c2 := &RabbitMQConsumeChannel{Ch: mock_ch_consume}
		if err := c2.Close(); err != nil {
			t.Fatalf("unexpected error on Close() consume: %v", err)
		}
		if !mock_ch_consume.CloseCalled {
			t.Fatalf("expected mock channel Close consume to be called")
		}
	})
}

func TestRabbitMQConsumeChannel_Client(t *testing.T) {
	client := &RabbitMQClient{}
	cc := &RabbitMQConsumeChannel{ClientData: client}
	if cc.Client() != client {
		t.Fatalf("expected consume.Client() to return client")
	}
}

func TestRabbitMQProduceChannel_Close(t *testing.T) {
	t.Run("nil channel", func(t *testing.T) {
		var nil_produce *RabbitMQProduceChannel
		if err := nil_produce.Close(); err.Error() != "RabbitMQClient producer is nil - broker connection failed" {
			t.Fatalf("unexpected error for nil produce channel, got: %v", err)
		}
	})

	t.Run("nil ch field", func(t *testing.T) {
		p1 := &RabbitMQProduceChannel{Ch: nil}
		if err := p1.Close(); err.Error() != "RabbitMQ produce-connection is nil - broker not available" {
			t.Fatalf("unexpected error for nil channel produce, got: %v", err)
		}
	})

	t.Run("nil replyCh field", func(t *testing.T) {
		p_1 := &RabbitMQProduceChannel{
			Ch:      &mocks.MockAMQPChannel{},
			ReplyCh: nil,
		}
		if err := p_1.Close(); err.Error() != "RabbitMQ consume-connection in produce is nil - broker not available" {
			t.Fatalf("unexpected error for nil replyCh produce, got: %v", err)
		}
	})

	t.Run("successful close", func(t *testing.T) {
		mock_ch_prod := &mocks.MockAMQPChannel{}
		mock_ch_prod_reply := &mocks.MockAMQPChannel{}
		p2 := &RabbitMQProduceChannel{Ch: mock_ch_prod, ReplyCh: mock_ch_prod_reply}
		if err := p2.Close(); err != nil {
			t.Fatalf("unexpected error on Close() produce: %v", err)
		}
		if !mock_ch_prod.CloseCalled {
			t.Fatalf("expected mock channel Close produce to be called")
		}
	})
}

func TestRabbitMQProduceChannel_Client(t *testing.T) {
	client := &RabbitMQClient{}
	pc := &RabbitMQProduceChannel{ClientData: client}
	if pc.Client() != client {
		t.Fatalf("expected produce.Client() to return client")
	}
}

func TestRabbitMQClient_NewConsumeChannel(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var nil_client *RabbitMQClient
		_, err := nil_client.NewConsumeChannel("test_event")
		if err == nil {
			t.Fatal("expected error when creating consume channel from nil client")
		}
		if err.Error() != "RabbitMQClient consumer is nil - broker connection failed" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("nil connection", func(t *testing.T) {
		client := &RabbitMQClient{Conn: nil}
		_, err := client.NewConsumeChannel("test_event")
		if err == nil {
			t.Fatal("expected error for nil Conn in NewConsumeChannel")
		}
		if err.Error() != "RabbitMQ consume-connection is nil - broker not available" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("client shutting down", func(t *testing.T) {
		client := &RabbitMQClient{
			Conn: &mocks.MockAMQPConnection{},
		}
		client.SetShuttingDown(true)
		_, err := client.NewConsumeChannel("test_event")
		if err == nil {
			t.Fatal("expected error when client is shutting down (consume)")
		}
		if err.Error() != "client is shutting down - cannot create new consume channel" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("connection Channel() returns error", func(t *testing.T) {
		bad_conn := &mocks.MockAMQPConnection{Err: fmt.Errorf("channel error")}
		client := &RabbitMQClient{Conn: bad_conn}
		_, err := client.NewConsumeChannel("test_event")
		if err == nil {
			t.Fatal("expected error when Conn.Channel returns error (consume)")
		}
		if err.Error() != "channel error" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("success path", func(t *testing.T) {
		ok_chan := &mocks.MockAMQPChannel{}
		ok_conn := &mocks.MockAMQPConnection{Ch: ok_chan}
		client := &RabbitMQClient{Conn: ok_conn}
		cc, err := client.NewConsumeChannel("test_event")
		if err != nil {
			t.Fatalf("unexpected error creating consume channel: %v", err)
		}
		if cc.Client() != client {
			t.Fatal("consume channel Client() mismatch")
		}
		// Проверяем, что возвращается правильный тип
		if _, ok := cc.(*RabbitMQConsumeChannel); !ok {
			t.Fatal("expected RabbitMQConsumeChannel type")
		}
	})
}

func TestRabbitMQClient_NewProduceChannel(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		var nil_client *RabbitMQClient
		_, err := nil_client.NewProduceChannel("test_event")
		if err == nil {
			t.Fatal("expected error when creating produce channel from nil client")
		}
		if err.Error() != "RabbitMQClient producer is nil - broker connection failed" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("nil connection", func(t *testing.T) {
		client := &RabbitMQClient{Conn: nil}
		_, err := client.NewProduceChannel("test_event")
		if err == nil {
			t.Fatal("expected error for nil Conn in NewProduceChannel")
		}
		if err.Error() != "RabbitMQ produce-connection is nil - broker not available" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("client shutting down", func(t *testing.T) {
		client := &RabbitMQClient{
			Conn: &mocks.MockAMQPConnection{},
		}
		client.SetShuttingDown(true)
		_, err := client.NewProduceChannel("test_event")
		if err == nil {
			t.Fatal("expected error when client is shutting down (produce)")
		}
		if err.Error() != "client is shutting down - cannot create new produce channel" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("connection Channel() returns error", func(t *testing.T) {
		bad_conn := &mocks.MockAMQPConnection{Err: fmt.Errorf("channel error")}
		client := &RabbitMQClient{Conn: bad_conn}
		_, err := client.NewProduceChannel("test_event")
		if err == nil {
			t.Fatal("expected error when Conn.Channel returns error (produce)")
		}
		if err.Error() != "channel error" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
	})

	t.Run("event not found in EventsPublish", func(t *testing.T) {
		ok_chan := &mocks.MockAMQPChannel{}
		ok_conn := &mocks.MockAMQPConnection{Ch: ok_chan}
		client := &RabbitMQClient{
			Conn:          ok_conn,
			EventsPublish: make(map[string]models.EventType),
		}
		_, err := client.NewProduceChannel("nonexistent_event")
		if err == nil {
			t.Fatal("expected error when event not found in EventsPublish")
		}
		if err.Error() != "event nonexistent_event not found in EventPublish" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
		// Проверяем, что каналы были закрыты при ошибке
		if !ok_chan.CloseCalled {
			t.Fatal("expected channels to be closed when event not found")
		}
	})

	t.Run("no reply queue configuration", func(t *testing.T) {
		ok_chan := &mocks.MockAMQPChannel{}
		ok_conn := &mocks.MockAMQPConnection{Ch: ok_chan}
		client := &RabbitMQClient{
			Conn: ok_conn,
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: nil, // nil reply queue
				},
			},
		}
		_, err := client.NewProduceChannel("test_event")
		if err == nil {
			t.Fatal("expected error when ReplyToQueue is nil")
		}
		if err.Error() != "no reply queue configuration for event test_event" {
			t.Fatalf("expected specific error message, got: %v", err)
		}
		// Проверяем, что каналы были закрыты при ошибке
		if !ok_chan.CloseCalled {
			t.Fatal("expected channels to be closed when ReplyToQueue is nil")
		}
	})

	t.Run("success path", func(t *testing.T) {
		ok_chan := &mocks.MockAMQPChannel{}
		ok_conn := &mocks.MockAMQPConnection{Ch: ok_chan}
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Conn: ok_conn,
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}
		pc, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("unexpected error creating produce channel: %v", err)
		}
		if pc.Client() != client {
			t.Fatal("produce channel Client() mismatch")
		}
		// Проверяем, что возвращается правильный тип
		if _, ok := pc.(*RabbitMQProduceChannel); !ok {
			t.Fatal("expected RabbitMQProduceChannel type")
		}
	})
}

func TestNewConsumeContext(t *testing.T) {
	t.Run("successful creation", func(t *testing.T) {
		client := &RabbitMQClient{}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{}
		eventSpec := models.EventType{
			Queue: "test_queue",
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		if cc == nil {
			t.Fatal("expected non-nil ConsumeContext")
		}

		// Проверяем, что возвращается правильный тип
		if _, ok := cc.(*consumeContext); !ok {
			t.Fatal("expected consumeContext type")
		}
	})
}

func TestNewConsumeContextResponse(t *testing.T) {
	t.Run("successful creation", func(t *testing.T) {
		client := &RabbitMQClient{}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{}
		eventSpec := models.EventType{
			Queue: "test_queue",
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		if ccr == nil {
			t.Fatal("expected non-nil ConsumeContextResponse")
		}

		// Проверяем, что возвращается правильный тип
		if _, ok := ccr.(*consumeContextResponse); !ok {
			t.Fatal("expected consumeContextResponse type")
		}
	})
}

func TestConsumeContext_Ack(t *testing.T) {
	t.Run("successful ack", func(t *testing.T) {
		client := &RabbitMQClient{}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue: "test_queue",
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Ack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}
	})
}

func TestConsumeContextResponse_Ack(t *testing.T) {
	t.Run("ack with nil response", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Ack(nil)

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что sendReply был вызван (публикация в очередь)
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}
		if string(pub.Body) != `"processed"` {
			t.Fatalf("expected body 'processed', got '%s'", string(pub.Body))
		}
	})

	t.Run("ack with custom response", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		customResponse := map[string]string{"status": "success", "data": "test"}
		ccr.Ack(customResponse)

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что sendReply был вызван (публикация в очередь)
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}
		// Проверяем, что тело содержит ожидаемые поля (порядок может быть разным)
		bodyStr := string(pub.Body)
		if !contains(bodyStr, "status") || !contains(bodyStr, "success") || !contains(bodyStr, "data") || !contains(bodyStr, "test") {
			t.Fatalf("expected body to contain status, success, data, test, got '%s'", bodyStr)
		}
	})

	t.Run("ack without reply queue", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: nil, // нет reply queue
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)

		ccr.Ack(nil)

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что sendReply НЕ был вызван (нет публикаций)
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})
	t.Run("ack with sendReply error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Ack - должна обработать ошибку sendReply gracefully
		ctx.Ack("test response")

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite sendReply error")
		}

		// Проверяем, что была попытка публикации (но она не записалась из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})
}

func TestConsumeContext_Nack(t *testing.T) {
	t.Run("MaxRetries is nil - should call Reject", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"dlq": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)},
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: "dlq",
			MaxRetries:  nil, // nil MaxRetries
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Nack()

		// Проверяем, что Delivery.Ack() был вызван (через Reject)
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение было отправлено в dead letter queue
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish to DLQ, got %d", len(ch.Publishes))
		}
	})

	t.Run("retry count below MaxRetries - should move to retry", func(t *testing.T) {
		maxRetries := 3
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					retryQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)}, // 1 < 3
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение было отправлено в retry queue
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish to retry queue, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}

		// Проверяем, что retry count был увеличен
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(2) && retryCount != 2 {
			t.Fatalf("expected retry count 2, got %v (type: %T)", retryCount, retryCount)
		}
	})

	t.Run("retry count exceeds MaxRetries - should move to dead letter", func(t *testing.T) {
		maxRetries := 2
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(2)}, // 2 >= 2
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
			MaxRetries:  &maxRetries,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение было отправлено в dead letter queue
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish to DLQ, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}

		// Проверяем метаданные DLQ
		if pub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", pub.Headers["x-dlq-reason"])
		}
		if pub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", pub.Headers["x-original-queue"])
		}
	})
	t.Run("nack with moveToRetry error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					retryQueue: {Exchange: "ex", RoutingKey: "retry_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		ctx := &consumeContext{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Nack - должна обработать ошибку moveToRetry gracefully
		ctx.Nack()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite moveToRetry error")
		}

		// Проверяем, что была попытка публикации (но она не записалась из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})

	t.Run("nack with MoveToDeadLetter error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(3)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
			MaxRetries:   &maxRetries,
		}

		ctx := &consumeContext{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Nack - должна обработать ошибку MoveToDeadLetter gracefully
		ctx.Nack()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite MoveToDeadLetter error")
		}

		// Проверяем, что была попытка публикации (но она не записалась из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})
}

func TestConsumeContextResponse_Nack(t *testing.T) {
	t.Run("MaxRetries is nil - should call Reject", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			RplTo:  "reply_queue",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)},
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
			MaxRetries:   nil, // nil MaxRetries
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что было 2 публикации: error reply + DLQ (через Reject)
		if len(ch.Publishes) != 2 {
			t.Fatalf("expected 2 publishes (error reply + DLQ), got %d", len(ch.Publishes))
		}
	})

	t.Run("retry count below MaxRetries - should move to retry", func(t *testing.T) {
		maxRetries := 3
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					retryQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)}, // 1 < 3
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение было отправлено в retry queue
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish to retry queue, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}

		// Проверяем, что retry count был увеличен
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(2) && retryCount != 2 {
			t.Fatalf("expected retry count 2, got %v (type: %T)", retryCount, retryCount)
		}
	})

	t.Run("retry count exceeds MaxRetries with reply queue - should send error reply and move to DLQ", func(t *testing.T) {
		maxRetries := 2
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			RplTo:  "reply_queue",
			Hdrs:   amqp.Table{"x-retry-count": int32(2)}, // 2 >= 2
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
			MaxRetries:   &maxRetries,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что было 2 публикации: error reply + DLQ
		if len(ch.Publishes) != 2 {
			t.Fatalf("expected 2 publishes (error reply + DLQ), got %d", len(ch.Publishes))
		}

		// Проверяем error reply (первая публикация)
		errorReply := ch.Publishes[0]
		if errorReply.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", errorReply.CorrelationId)
		}

		// Проверяем содержимое error reply
		bodyStr := string(errorReply.Body)
		if !contains(bodyStr, "error") || !contains(bodyStr, "moved to dead letter") || !contains(bodyStr, "test-correlation-id") {
			t.Fatalf("expected error reply to contain error, moved to dead letter, test-correlation-id, got '%s'", bodyStr)
		}

		// Проверяем DLQ публикацию (вторая публикация)
		dlqPub := ch.Publishes[1]
		if dlqPub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected DLQ correlation ID 'test-correlation-id', got '%s'", dlqPub.CorrelationId)
		}

		// Проверяем метаданные DLQ
		if dlqPub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", dlqPub.Headers["x-dlq-reason"])
		}
		if dlqPub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", dlqPub.Headers["x-original-queue"])
		}
	})

	t.Run("retry count exceeds MaxRetries without reply queue - should only move to DLQ", func(t *testing.T) {
		maxRetries := 2
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(2)}, // 2 >= 2
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			DeadToQueue:  dlq,
			ReplyToQueue: nil, // нет reply queue
			MaxRetries:   &maxRetries,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Nack()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что была только 1 публикация: DLQ (нет error reply)
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish (DLQ only), got %d", len(ch.Publishes))
		}

		// Проверяем DLQ публикацию
		dlqPub := ch.Publishes[0]
		if dlqPub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected DLQ correlation ID 'test-correlation-id', got '%s'", dlqPub.CorrelationId)
		}

		// Проверяем метаданные DLQ
		if dlqPub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", dlqPub.Headers["x-dlq-reason"])
		}
		if dlqPub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", dlqPub.Headers["x-original-queue"])
		}
	})

	t.Run("nack with moveToRetry error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					retryQueue: {Exchange: "ex", RoutingKey: "retry_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Nack - должна обработать ошибку moveToRetry gracefully
		ctx.Nack()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite moveToRetry error")
		}

		// Проверяем, что была попытка публикации (но она не записалась из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})

	t.Run("nack with sendReply error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(3)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
			MaxRetries:   &maxRetries,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Nack - должна обработать ошибку sendReply gracefully
		ctx.Nack()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite sendReply error")
		}

		// Проверяем, что была попытка публикации (но они не записались из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})

	t.Run("nack with MoveToDeadLetter error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(3)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
			MaxRetries:   &maxRetries,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Nack - должна обработать ошибку MoveToDeadLetter gracefully
		ctx.Nack()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite MoveToDeadLetter error")
		}

		// Проверяем, что была попытка публикации (но они не записались из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})
}

func TestConsumeContext_Reject(t *testing.T) {
	t.Run("reject message - should move to dead letter", func(t *testing.T) {
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Hdrs:   amqp.Table{"x-retry-count": int32(1)},
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Reject()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение было отправлено в dead letter queue
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish to DLQ, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}

		// Проверяем метаданные DLQ (MoveToDeadLetter всегда устанавливает "max_retries_exceeded")
		if pub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", pub.Headers["x-dlq-reason"])
		}
		if pub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", pub.Headers["x-original-queue"])
		}
	})

	t.Run("reject message without DLQ config - should still ack", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: "", // нет DLQ
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		cc := NewConsumeContext(base)
		cc.Reject()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что сообщение НЕ было отправлено (нет DLQ)
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes (no DLQ), got %d", len(ch.Publishes))
		}
	})

	t.Run("reject with MoveToDeadLetter error - should handle gracefully", func(t *testing.T) {
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
		}

		ctx := &consumeContext{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Reject - должна обработать ошибку MoveToDeadLetter gracefully
		ctx.Reject()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite MoveToDeadLetter error")
		}

		// Проверяем, что была попытка публикации (но она не записалась из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})
}

func TestConsumeContextResponse_Reject(t *testing.T) {
	t.Run("reject with reply queue - should send error reply and move to DLQ", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			RplTo:  "reply_queue",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Reject()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что было 2 публикации: error reply + DLQ
		if len(ch.Publishes) != 2 {
			t.Fatalf("expected 2 publishes (error reply + DLQ), got %d", len(ch.Publishes))
		}

		// Проверяем error reply (первая публикация)
		errorReply := ch.Publishes[0]
		if errorReply.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", errorReply.CorrelationId)
		}

		// Проверяем содержимое error reply
		bodyStr := string(errorReply.Body)
		if !contains(bodyStr, "error") || !contains(bodyStr, "rejected") || !contains(bodyStr, "test-correlation-id") {
			t.Fatalf("expected error reply to contain error, rejected, test-correlation-id, got '%s'", bodyStr)
		}

		// Проверяем DLQ публикацию (вторая публикация)
		dlqPub := ch.Publishes[1]
		if dlqPub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected DLQ correlation ID 'test-correlation-id', got '%s'", dlqPub.CorrelationId)
		}

		// Проверяем метаданные DLQ
		if dlqPub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", dlqPub.Headers["x-dlq-reason"])
		}
		if dlqPub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", dlqPub.Headers["x-original-queue"])
		}
	})

	t.Run("reject without reply queue - should only move to DLQ", func(t *testing.T) {
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			DeadToQueue:  dlq,
			ReplyToQueue: nil, // нет reply queue
		}

		base := &RabbitMQConsumeContext{
			Context:    context.Background(),
			Ch:         ch,
			Delivery:   delivery,
			EventSpec:  eventSpec,
			ClientData: client,
		}

		ccr := NewConsumeContextResponse(base)
		ccr.Reject()

		// Проверяем, что Delivery.Ack() был вызван
		if !delivery.AckCalled {
			t.Fatal("expected Delivery.Ack() to be called")
		}

		// Проверяем, что была только 1 публикация: DLQ (нет error reply)
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish (DLQ only), got %d", len(ch.Publishes))
		}

		// Проверяем DLQ публикацию
		dlqPub := ch.Publishes[0]
		if dlqPub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected DLQ correlation ID 'test-correlation-id', got '%s'", dlqPub.CorrelationId)
		}

		// Проверяем метаданные DLQ
		if dlqPub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", dlqPub.Headers["x-dlq-reason"])
		}
		if dlqPub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", dlqPub.Headers["x-original-queue"])
		}
	})
	t.Run("reject with sendReply error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			RplTo:  replyQueue,
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Reject - должна обработать ошибку sendReply gracefully
		ctx.Reject()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite sendReply error")
		}

		// Проверяем, что была попытка публикации (но они не записались из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})

	t.Run("reject with MoveToDeadLetter error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
					dlq:        {Exchange: "ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{
			PublishErr: fmt.Errorf("publish failed"),
		}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			RplTo:  replyQueue,
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			ReplyToQueue: &replyQueue,
			DeadToQueue:  dlq,
		}

		ctx := &consumeContextResponse{
			&RabbitMQConsumeContext{
				ClientData: client,
				Ch:         ch,
				Delivery:   delivery,
				EventSpec:  eventSpec,
			},
		}

		// Вызываем Reject - должна обработать ошибку MoveToDeadLetter gracefully
		ctx.Reject()

		// Проверяем, что сообщение все равно было ack'нуто
		if !delivery.AckCalled {
			t.Fatal("expected delivery to be acked despite MoveToDeadLetter error")
		}

		// Проверяем, что была попытка публикации (но они не записались из-за ошибки)
		// Это правильное поведение - мок не записывает сообщения при ошибке
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes due to error, got %d", len(ch.Publishes))
		}
	})
}

func TestGetRetryCount(t *testing.T) {
	t.Run("nil headers - should return 0", func(t *testing.T) {
		result := getRetryCount(nil)
		if result != 0 {
			t.Fatalf("expected 0 for nil headers, got %d", result)
		}
	})

	t.Run("empty headers - should return 0", func(t *testing.T) {
		headers := amqp.Table{}
		result := getRetryCount(headers)
		if result != 0 {
			t.Fatalf("expected 0 for empty headers, got %d", result)
		}
	})

	t.Run("headers without x-retry-count - should return 0", func(t *testing.T) {
		headers := amqp.Table{
			"other-header": "value",
			"another":      int32(123),
		}
		result := getRetryCount(headers)
		if result != 0 {
			t.Fatalf("expected 0 for headers without x-retry-count, got %d", result)
		}
	})

	t.Run("headers with x-retry-count as int32 - should return correct value", func(t *testing.T) {
		headers := amqp.Table{
			"x-retry-count": int32(5),
			"other-header":  "value",
		}
		result := getRetryCount(headers)
		if result != 5 {
			t.Fatalf("expected 5 for x-retry-count=5, got %d", result)
		}
	})

	t.Run("headers with x-retry-count as int - should return 0", func(t *testing.T) {
		headers := amqp.Table{
			"x-retry-count": 5, // int instead of int32
			"other-header":  "value",
		}
		result := getRetryCount(headers)
		if result != 0 {
			t.Fatalf("expected 0 for x-retry-count as int (not int32), got %d", result)
		}
	})

	t.Run("headers with x-retry-count as string - should return 0", func(t *testing.T) {
		headers := amqp.Table{
			"x-retry-count": "5", // string instead of int32
			"other-header":  "value",
		}
		result := getRetryCount(headers)
		if result != 0 {
			t.Fatalf("expected 0 for x-retry-count as string, got %d", result)
		}
	})

	t.Run("headers with x-retry-count as int32(0) - should return 0", func(t *testing.T) {
		headers := amqp.Table{
			"x-retry-count": int32(0),
			"other-header":  "value",
		}
		result := getRetryCount(headers)
		if result != 0 {
			t.Fatalf("expected 0 for x-retry-count=0, got %d", result)
		}
	})

	t.Run("headers with x-retry-count as int32(10) - should return 10", func(t *testing.T) {
		headers := amqp.Table{
			"x-retry-count": int32(10),
			"other-header":  "value",
		}
		result := getRetryCount(headers)
		if result != 10 {
			t.Fatalf("expected 10 for x-retry-count=10, got %d", result)
		}
	})
}

func TestMoveToRetry(t *testing.T) {
	t.Run("successful retry - should publish to retry queue", func(t *testing.T) {
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					retryQueue: {Exchange: "retry_ex", RoutingKey: "retry_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId:  "test-correlation-id",
			RplTo:   "reply_queue",
			CntntTp: "application/json",
			Bd:      []byte(`{"test": "data"}`),
			Hdrs:    amqp.Table{"existing": "header"},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		err := moveToRetry(client, ch, eventSpec, delivery, 2)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		// Note: MockAMQPChannel не сохраняет exchange и routing key, только Publishing
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}
		if pub.ReplyTo != "reply_queue" {
			t.Fatalf("expected reply to 'reply_queue', got '%s'", pub.ReplyTo)
		}
		if pub.ContentType != "application/json" {
			t.Fatalf("expected content type 'application/json', got '%s'", pub.ContentType)
		}
		if string(pub.Body) != `{"test": "data"}` {
			t.Fatalf("expected body '{\"test\": \"data\"}', got '%s'", string(pub.Body))
		}

		// Проверяем заголовки
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(2) && retryCount != 2 {
			t.Fatalf("expected retry count 2, got %v (type: %T)", retryCount, retryCount)
		}
		if pub.Headers["existing"] != "header" {
			t.Fatalf("expected existing header 'header', got '%v'", pub.Headers["existing"])
		}
		if pub.Headers["x-retry-timestamp"] == nil {
			t.Fatal("expected x-retry-timestamp to be set")
		}
	})

	t.Run("RetryToQueue is nil - should return error", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: nil, // nil retry queue
		}

		err := moveToRetry(client, ch, eventSpec, delivery, 1)

		// Проверяем, что есть ошибка
		if err == nil {
			t.Fatal("expected error for nil RetryToQueue")
		}
		if !contains(err.Error(), "retry queue not configured") {
			t.Fatalf("expected error about retry queue not configured, got '%s'", err.Error())
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("retry queue not found in config - should return error", func(t *testing.T) {
		retryQueue := "nonexistent_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"other_queue": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: &retryQueue,
		}

		err := moveToRetry(client, ch, eventSpec, delivery, 1)

		// Проверяем, что есть ошибка
		if err == nil {
			t.Fatal("expected error for nonexistent retry queue")
		}
		if !contains(err.Error(), "retry queue nonexistent_queue not found in config") {
			t.Fatalf("expected error about retry queue not found, got '%s'", err.Error())
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("nil headers - should create new headers", func(t *testing.T) {
		retryQueue := "retry_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					retryQueue: {Exchange: "retry_ex", RoutingKey: "retry_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId:  "test-correlation-id",
			RplTo:   "reply_queue",
			CntntTp: "application/json",
			Bd:      []byte(`{"test": "data"}`),
			Hdrs:    nil, // nil headers
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:        "test_queue",
			RetryToQueue: &retryQueue,
			MaxRetries:   &maxRetries,
		}

		err := moveToRetry(client, ch, eventSpec, delivery, 1)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем заголовки
		pub := ch.Publishes[0]
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(1) && retryCount != 1 {
			t.Fatalf("expected retry count 1, got %v (type: %T)", retryCount, retryCount)
		}
		if pub.Headers["x-retry-timestamp"] == nil {
			t.Fatal("expected x-retry-timestamp to be set")
		}
	})
}

func TestMoveToDeadLetter(t *testing.T) {
	t.Run("successful move to DLQ - should publish with metadata", func(t *testing.T) {
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "dlq_ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId:  "test-correlation-id",
			RplTo:   "reply_queue",
			CntntTp: "application/json",
			Bd:      []byte(`{"test": "data"}`),
			Hdrs:    amqp.Table{"existing": "header", "x-retry-count": int32(2)},
		}
		maxRetries := 3
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
			MaxRetries:  &maxRetries,
		}

		err := MoveToDeadLetter(client, ch, eventSpec, delivery)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != "test-correlation-id" {
			t.Fatalf("expected correlation ID 'test-correlation-id', got '%s'", pub.CorrelationId)
		}
		if pub.ReplyTo != "reply_queue" {
			t.Fatalf("expected reply to 'reply_queue', got '%s'", pub.ReplyTo)
		}
		if pub.ContentType != "application/json" {
			t.Fatalf("expected content type 'application/json', got '%s'", pub.ContentType)
		}
		if string(pub.Body) != `{"test": "data"}` {
			t.Fatalf("expected body '{\"test\": \"data\"}', got '%s'", string(pub.Body))
		}

		// Проверяем DLQ метаданные
		if pub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", pub.Headers["x-dlq-reason"])
		}
		if pub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", pub.Headers["x-original-queue"])
		}
		if pub.Headers["x-dlq-service"] != "broker_client" {
			t.Fatalf("expected DLQ service 'broker_client', got '%v'", pub.Headers["x-dlq-service"])
		}
		maxRetriesVal, ok := pub.Headers["x-max-retries"]
		if !ok {
			t.Fatal("expected x-max-retries header to be present")
		}
		if maxRetriesVal != int32(3) && maxRetriesVal != 3 {
			t.Fatalf("expected max retries 3, got %v (type: %T)", maxRetriesVal, maxRetriesVal)
		}
		if pub.Headers["x-dlq-timestamp"] == nil {
			t.Fatal("expected x-dlq-timestamp to be set")
		}

		// Проверяем, что существующие заголовки сохранены
		if pub.Headers["existing"] != "header" {
			t.Fatalf("expected existing header 'header', got '%v'", pub.Headers["existing"])
		}

		// Проверяем retry count
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(2) && retryCount != 2 {
			t.Fatalf("expected retry count 2, got %v (type: %T)", retryCount, retryCount)
		}
	})

	t.Run("DLQ not found in config - should return error", func(t *testing.T) {
		dlq := "nonexistent_dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"other_queue": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
		}

		err := MoveToDeadLetter(client, ch, eventSpec, delivery)

		// Проверяем, что есть ошибка
		if err == nil {
			t.Fatal("expected error for nonexistent DLQ")
		}
		if !contains(err.Error(), "dead-letter queue nonexistent_dlq not found in config") {
			t.Fatalf("expected error about DLQ not found, got '%s'", err.Error())
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("nil headers - should create new headers", func(t *testing.T) {
		dlq := "dlq"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					dlq: {Exchange: "dlq_ex", RoutingKey: "dlq_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		delivery := &mocks.MockDelivery{
			CorrId:  "test-correlation-id",
			RplTo:   "reply_queue",
			CntntTp: "application/json",
			Bd:      []byte(`{"test": "data"}`),
			Hdrs:    nil, // nil headers
		}
		eventSpec := models.EventType{
			Queue:       "test_queue",
			DeadToQueue: dlq,
			MaxRetries:  nil, // nil MaxRetries
		}

		err := MoveToDeadLetter(client, ch, eventSpec, delivery)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем заголовки
		pub := ch.Publishes[0]
		if pub.Headers["x-dlq-reason"] != "max_retries_exceeded" {
			t.Fatalf("expected DLQ reason 'max_retries_exceeded', got '%v'", pub.Headers["x-dlq-reason"])
		}
		if pub.Headers["x-original-queue"] != "test_queue" {
			t.Fatalf("expected original queue 'test_queue', got '%v'", pub.Headers["x-original-queue"])
		}
		if pub.Headers["x-dlq-service"] != "broker_client" {
			t.Fatalf("expected DLQ service 'broker_client', got '%v'", pub.Headers["x-dlq-service"])
		}
		maxRetriesVal, ok := pub.Headers["x-max-retries"]
		if !ok {
			t.Fatal("expected x-max-retries header to be present")
		}
		if maxRetriesVal != int32(0) && maxRetriesVal != 0 {
			t.Fatalf("expected max retries 0 (nil MaxRetries), got %v (type: %T)", maxRetriesVal, maxRetriesVal)
		}
		if pub.Headers["x-dlq-timestamp"] == nil {
			t.Fatal("expected x-dlq-timestamp to be set")
		}

		// Проверяем retry count (должен быть 0 для nil headers)
		retryCount, ok := pub.Headers["x-retry-count"]
		if !ok {
			t.Fatal("expected x-retry-count header to be present")
		}
		if retryCount != int32(0) && retryCount != 0 {
			t.Fatalf("expected retry count 0, got %v (type: %T)", retryCount, retryCount)
		}
	})
}

func TestSendReply(t *testing.T) {
	t.Run("successful reply - should publish to reply queue", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "reply_ex", RoutingKey: "reply_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		corrId := "test-correlation-id"
		status := "ok"
		body := map[string]string{"result": "success", "data": "test"}

		err := sendReply(client, ch, replyQueue, corrId, status, body)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != corrId {
			t.Fatalf("expected correlation ID '%s', got '%s'", corrId, pub.CorrelationId)
		}
		if pub.ContentType != "application/json" {
			t.Fatalf("expected content type 'application/json', got '%s'", pub.ContentType)
		}

		// Проверяем заголовки
		if pub.Headers["x-response-status"] != status {
			t.Fatalf("expected response status '%s', got '%v'", status, pub.Headers["x-response-status"])
		}

		// Проверяем тело (JSON)
		bodyStr := string(pub.Body)
		if !contains(bodyStr, "result") || !contains(bodyStr, "success") || !contains(bodyStr, "data") || !contains(bodyStr, "test") {
			t.Fatalf("expected body to contain result, success, data, test, got '%s'", bodyStr)
		}
	})

	t.Run("empty reply_to - should return nil without publishing", func(t *testing.T) {
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		corrId := "test-correlation-id"
		status := "ok"
		body := "test data"

		err := sendReply(client, ch, "", corrId, status, body)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("reply queue not found in config - should return error", func(t *testing.T) {
		replyQueue := "nonexistent_reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"other_queue": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		corrId := "test-correlation-id"
		status := "ok"
		body := "test data"

		err := sendReply(client, ch, replyQueue, corrId, status, body)

		// Проверяем, что есть ошибка
		if err == nil {
			t.Fatal("expected error for nonexistent reply queue")
		}
		if !contains(err.Error(), "reply queue nonexistent_reply_queue not found in config") {
			t.Fatalf("expected error about reply queue not found, got '%s'", err.Error())
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("invalid JSON body - should return error", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "reply_ex", RoutingKey: "reply_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		corrId := "test-correlation-id"
		status := "ok"
		// Создаем объект, который нельзя сериализовать в JSON
		body := make(chan int) // каналы нельзя сериализовать в JSON

		err := sendReply(client, ch, replyQueue, corrId, status, body)

		// Проверяем, что есть ошибка
		if err == nil {
			t.Fatal("expected error for invalid JSON body")
		}
		if !contains(err.Error(), "failed to marshal response body") {
			t.Fatalf("expected error about JSON marshaling, got '%s'", err.Error())
		}

		// Проверяем, что публикаций не было
		if len(ch.Publishes) != 0 {
			t.Fatalf("expected 0 publishes, got %d", len(ch.Publishes))
		}
	})

	t.Run("string body - should serialize correctly", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "reply_ex", RoutingKey: "reply_rk"},
				},
			},
		}
		ch := &mocks.MockAMQPChannel{}
		corrId := "test-correlation-id"
		status := "failed"
		body := "simple string response"

		err := sendReply(client, ch, replyQueue, corrId, status, body)
		// Проверяем, что ошибки нет
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Проверяем, что была 1 публикация
		if len(ch.Publishes) != 1 {
			t.Fatalf("expected 1 publish, got %d", len(ch.Publishes))
		}

		// Проверяем содержимое публикации
		pub := ch.Publishes[0]
		if pub.CorrelationId != corrId {
			t.Fatalf("expected correlation ID '%s', got '%s'", corrId, pub.CorrelationId)
		}
		if pub.Headers["x-response-status"] != status {
			t.Fatalf("expected response status '%s', got '%v'", status, pub.Headers["x-response-status"])
		}

		// Проверяем тело (JSON строка)
		bodyStr := string(pub.Body)
		if bodyStr != `"simple string response"` {
			t.Fatalf("expected body '\"simple string response\"', got '%s'", bodyStr)
		}
	})
}

// Кастомный мок для тестирования горутины reply handler
type testReplyChannel struct {
	*mocks.MockAMQPChannel
	replyMsgs chan domain.IAMQPDelivery
}

func (t *testReplyChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
	if t.ConsumeErr != nil {
		return nil, t.ConsumeErr
	}
	return t.replyMsgs, nil
}

func TestNewProduceChannel_ReplyHandlerGoroutine(t *testing.T) {
	t.Run("successful reply processing", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}

		// Создаем канал для reply queue
		replyMsgs := make(chan domain.IAMQPDelivery, 10)

		// Создаем кастомный мок канал
		replyCh := &testReplyChannel{
			MockAMQPChannel: &mocks.MockAMQPChannel{},
			replyMsgs:       replyMsgs,
		}

		conn := &mocks.MockAMQPConnection{
			Ch: replyCh,
		}
		client.Conn = conn

		// Создаем produce channel
		produceCh, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Даем время горутине запуститься
		time.Sleep(100 * time.Millisecond)

		// Регистрируем канал для ожидания ответа
		waitingChan := make(chan any, 1)
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.Lock()
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMap["test-correlation-id"] = waitingChan
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.Unlock()

		// Симулируем успешный ответ
		successMsg := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Bd:     []byte(`{"result": "success"}`),
			Hdrs:   amqp.Table{"x-response-status": "ok"},
		}
		replyMsgs <- successMsg

		// Ждем ответ
		select {
		case response := <-waitingChan:
			// Проверяем, что получили правильный ответ
			responseStr := string(response.([]byte))
			if !contains(responseStr, "success") {
				t.Fatalf("expected response to contain 'success', got '%s'", responseStr)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for response")
		}

		// Проверяем, что канал был удален из map
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.RLock()
		_, exists := produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMap["test-correlation-id"]
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.RUnlock()
		if exists {
			t.Fatal("expected channel to be removed from map")
		}

		// Закрываем канал для завершения горутины
		close(replyMsgs)
		produceCh.Close()
	})

	t.Run("error response processing", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}

		// Создаем канал для reply queue
		replyMsgs := make(chan domain.IAMQPDelivery, 10)

		// Создаем кастомный мок канал
		replyCh := &testReplyChannel{
			MockAMQPChannel: &mocks.MockAMQPChannel{},
			replyMsgs:       replyMsgs,
		}

		conn := &mocks.MockAMQPConnection{
			Ch: replyCh,
		}
		client.Conn = conn

		// Создаем produce channel
		produceCh, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Даем время горутине запуститься
		time.Sleep(100 * time.Millisecond)

		// Регистрируем канал для ожидания ответа
		waitingChan := make(chan any, 1)
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.Lock()
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMap["test-correlation-id"] = waitingChan
		produceCh.(*RabbitMQProduceChannel).AnsweringChannelsMutex.Unlock()

		// Симулируем ответ с ошибкой
		errorMsg := &mocks.MockDelivery{
			CorrId: "test-correlation-id",
			Bd:     []byte(`{"error": "processing failed"}`),
			Hdrs:   amqp.Table{"x-response-status": "failed"},
		}
		replyMsgs <- errorMsg

		// Ждем ответ
		select {
		case response := <-waitingChan:
			// Проверяем, что получили структурированный ответ об ошибке
			responseMap, ok := response.(map[string]any)
			if !ok {
				t.Fatalf("expected map response, got %T", response)
			}
			if responseMap["error"] != "message processing failed" {
				t.Fatalf("expected error 'message processing failed', got '%v'", responseMap["error"])
			}
			if responseMap["status"] != "failed" {
				t.Fatalf("expected status 'failed', got '%v'", responseMap["status"])
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for response")
		}

		// Закрываем канал для завершения горутины
		close(replyMsgs)
		produceCh.Close()
	})

	t.Run("message without correlation_id - should be acked and ignored", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}

		// Создаем канал для reply queue
		replyMsgs := make(chan domain.IAMQPDelivery, 10)

		// Создаем кастомный мок канал
		replyCh := &testReplyChannel{
			MockAMQPChannel: &mocks.MockAMQPChannel{},
			replyMsgs:       replyMsgs,
		}

		conn := &mocks.MockAMQPConnection{
			Ch: replyCh,
		}
		client.Conn = conn

		// Создаем produce channel
		produceCh, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Даем время горутине запуститься
		time.Sleep(100 * time.Millisecond)

		// Симулируем сообщение без correlation_id
		msgWithoutCorrId := &mocks.MockDelivery{
			CorrId: "", // пустой correlation_id
			Bd:     []byte(`{"result": "success"}`),
		}
		replyMsgs <- msgWithoutCorrId

		// Даем время на обработку
		time.Sleep(100 * time.Millisecond)

		// Проверяем, что сообщение было ack'нуто
		if !msgWithoutCorrId.AckCalled {
			t.Fatal("expected message without correlation_id to be acked")
		}

		// Закрываем канал для завершения горутины
		close(replyMsgs)
		produceCh.Close()
	})

	t.Run("message with unknown correlation_id - should be acked and ignored", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}

		// Создаем канал для reply queue
		replyMsgs := make(chan domain.IAMQPDelivery, 10)

		// Создаем кастомный мок канал
		replyCh := &testReplyChannel{
			MockAMQPChannel: &mocks.MockAMQPChannel{},
			replyMsgs:       replyMsgs,
		}

		conn := &mocks.MockAMQPConnection{
			Ch: replyCh,
		}
		client.Conn = conn

		// Создаем produce channel
		produceCh, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Даем время горутине запуститься
		time.Sleep(100 * time.Millisecond)

		// Симулируем сообщение с неизвестным correlation_id
		msgWithUnknownCorrId := &mocks.MockDelivery{
			CorrId: "unknown-correlation-id",
			Bd:     []byte(`{"result": "success"}`),
		}
		replyMsgs <- msgWithUnknownCorrId

		// Даем время на обработку
		time.Sleep(100 * time.Millisecond)

		// Проверяем, что сообщение было ack'нуто
		if !msgWithUnknownCorrId.AckCalled {
			t.Fatal("expected message with unknown correlation_id to be acked")
		}

		// Закрываем канал для завершения горутины
		close(replyMsgs)
		produceCh.Close()
	})

	t.Run("consume error - should handle gracefully", func(t *testing.T) {
		replyQueue := "reply_queue"
		client := &RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					replyQueue: {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"test_event": {
					Queue:        "test_queue",
					ReplyToQueue: &replyQueue,
				},
			},
		}

		// Создаем канал для reply queue
		replyMsgs := make(chan domain.IAMQPDelivery, 10)

		// Создаем кастомный мок канал с ошибкой
		replyCh := &testReplyChannel{
			MockAMQPChannel: &mocks.MockAMQPChannel{
				ConsumeErr: fmt.Errorf("consume error"),
			},
			replyMsgs: replyMsgs,
		}

		conn := &mocks.MockAMQPConnection{
			Ch: replyCh,
		}
		client.Conn = conn

		// Создаем produce channel
		produceCh, err := client.NewProduceChannel("test_event")
		if err != nil {
			t.Fatalf("expected no error, got %v", err)
		}

		// Даем время горутине запуститься и завершиться
		time.Sleep(100 * time.Millisecond)

		// Проверяем, что канал создался успешно (ошибка в горутине не влияет на создание канала)
		if produceCh == nil {
			t.Fatal("expected produce channel to be created")
		}

		// Закрываем канал
		produceCh.Close()
	})
}
