package broker_rmq

import (
	"context"
	"errors"
	"testing"
	"time"

	"broker_client/internal/rabbitmq/broker_service"
	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/mocks"
	"broker_client/internal/rabbitmq/models"
	ibroker "broker_client/pkg/ibroker_interface"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Моки

type invalidConsumeClient struct{}

func (p *invalidConsumeClient) Client() ibroker.IBrokerClient {
	return nil
}

func (p *invalidConsumeClient) Close() error {
	return nil
}

type invalidConsumeChannel struct {
	client *broker_service.RabbitMQClient
}

func (p *invalidConsumeChannel) Client() ibroker.IBrokerClient {
	return p.client
}

func (p *invalidConsumeChannel) Close() error {
	return nil
}

func TestConsumeMessageResponse(t *testing.T) {
	t.Run("nil_channel", func(t *testing.T) {
		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](nil, context.Background(), handler)
		if err == nil || err.Error() != "channel is nil - cannot consume" {
			t.Errorf("expected 'channel is nil - cannot consume', got %v", err)
		}
	})

	t.Run("invalid_client_type", func(t *testing.T) {
		ch := &invalidConsumeClient{}
		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "invalid client type, expected *RabbitMQClient" {
			t.Errorf("expected 'invalid client type, expected *RabbitMQClient', got %v", err)
		}
	})

	t.Run("client_shutting_down", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Устанавливаем флаг shutting down
		client.SetShuttingDown(true)

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "client is shutting down - cannot start consumer" {
			t.Errorf("expected 'client is shutting down - cannot start consumer', got %v", err)
		}
	})

	t.Run("channel_is_not_*broker_service.RabbitMQConsumeChannel", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{})

		// Создаем канал, который возвращает правильный тип клиента, но неправильный тип канала
		ch := &invalidConsumeChannel{client: baseClient}

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "channel is not *broker_service.RabbitMQConsumeChannel" {
			t.Errorf("expected 'channel is not *broker_service.RabbitMQConsumeChannel', got %v", err)
		}
	})

	t.Run("event_not_found", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"other": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "event evt not found in Subscribes" {
			t.Errorf("expected 'event evt not found in Subscribes', got %v", err)
		}
	})

	t.Run("qos_fail", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		prefetch := 10
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q", ConsumerPrefetch: &prefetch},
		}

		// Мокаем qosFunc для возврата ошибки
		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return errors.New("qos failed")
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "qos failed: qos failed" {
			t.Errorf("expected 'qos failed: qos failed', got %v", err)
		}
	})

	t.Run("consume_fail", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalConsumeFunc := broker_service.ConsumeFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Мокаем consumeFunc для возврата ошибки
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return nil, errors.New("consume failed")
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
		err := ConsumeMessageResponse[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "consume failed: consume failed" {
			t.Errorf("expected 'consume failed: consume failed', got %v", err)
		}
	})

	t.Run("successful_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		prefetch := 5
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q", ConsumerPrefetch: &prefetch},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Создаем канал для синхронизации
		handlerCalled := make(chan bool, 1)

		handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {
			// Проверяем, что handler был вызван с правильными данными
			if payload != "test data" {
				t.Errorf("expected payload 'test data', got '%s'", payload)
			}
			if headers["test-header"] != "test-value" {
				t.Errorf("expected header 'test-header'='test-value', got '%s'", headers["test-header"])
			}
			handlerCalled <- true
		}

		// Запускаем ConsumeMessageResponse в горутине
		done := make(chan bool, 1)
		go func() {
			err := ConsumeMessageResponse[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Отправляем сообщение в канал
		go func() {
			msg := &mocks.MockDelivery{
				Bd: []byte(`"test data"`),
				Hdrs: map[string]interface{}{
					"test-header": "test-value",
				},
			}
			deliveryCh <- msg
		}()

		// Ждем, пока handler будет вызван
		select {
		case <-handlerCalled:
			// OK - handler был вызван
		case <-time.After(3 * time.Second):
			t.Errorf("handler was not called in time")
		}

		// Закрываем канал, чтобы завершить цикл
		close(deliveryCh)

		// Ждем завершения горутины
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})

	t.Run("shutdown_during_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Запускаем ConsumeMessageResponse в горутине
		done := make(chan bool, 1)
		go func() {
			handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
			err := ConsumeMessageResponse[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Инициируем shutdown клиента
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancelShutdown()

		go func() {
			client.Shutdown(shutdownCtx)
		}()

		// Ждем завершения
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})

	t.Run("invalid_payload_during_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Запускаем ConsumeMessageResponse в горутине
		done := make(chan bool, 1)
		go func() {
			handler := func(ctx ibroker.ConsumeContextResponse, payload string, headers map[string]string) {}
			err := ConsumeMessageResponse[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Отправляем сообщение с невалидным JSON и заголовками
		go func() {
			time.Sleep(20 * time.Millisecond)
			msg := &mocks.MockDelivery{
				Bd: []byte("invalid json"),
				Hdrs: map[string]interface{}{
					"header1": "value1",
					"header2": 123,
					"header3": true,
					"header4": []string{"a", "b", "c"},
				},
			}
			deliveryCh <- msg
		}()

		// Ждем завершения
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})
}

func TestConsumeMessage(t *testing.T) {
	t.Run("nil_channel", func(t *testing.T) {
		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](nil, context.Background(), handler)
		if err == nil || err.Error() != "channel is nil - cannot consume" {
			t.Errorf("expected 'channel is nil - cannot consume', got %v", err)
		}
	})

	t.Run("invalid_client_type", func(t *testing.T) {
		ch := &invalidConsumeClient{}
		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "invalid client type, expected *RabbitMQClient" {
			t.Errorf("expected 'invalid client type, expected *RabbitMQClient', got %v", err)
		}
	})

	t.Run("client_shutting_down", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Устанавливаем флаг shutting down
		client.SetShuttingDown(true)

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "client is shutting down - cannot start consumer" {
			t.Errorf("expected 'client is shutting down - cannot start consumer', got %v", err)
		}
	})

	t.Run("channel_is_not_*broker_service.RabbitMQConsumeChannel", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{})

		// Создаем канал, который возвращает правильный тип клиента, но неправильный тип канала
		ch := &invalidConsumeChannel{client: baseClient}

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "channel is not *broker_service.RabbitMQConsumeChannel" {
			t.Errorf("expected 'channel is not *broker_service.RabbitMQConsumeChannel', got %v", err)
		}
	})

	t.Run("event_not_found", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"other": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "event evt not found in Subscribes" {
			t.Errorf("expected 'event evt not found in Subscribes', got %v", err)
		}
	})

	t.Run("qos_fail", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		prefetch := 10
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q", ConsumerPrefetch: &prefetch},
		}

		// Мокаем qosFunc для возврата ошибки
		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return errors.New("qos failed")
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "qos failed: qos failed" {
			t.Errorf("expected 'qos failed: qos failed', got %v", err)
		}
	})

	t.Run("consume_fail", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalConsumeFunc := broker_service.ConsumeFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Мокаем consumeFunc для возврата ошибки
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return nil, errors.New("consume failed")
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
		err := ConsumeMessage[string](ch, context.Background(), handler)
		if err == nil || err.Error() != "consume failed: consume failed" {
			t.Errorf("expected 'consume failed: consume failed', got %v", err)
		}
	})

	t.Run("successful_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		prefetch := 5
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q", ConsumerPrefetch: &prefetch},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Создаем канал для синхронизации
		handlerCalled := make(chan bool, 1)

		handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {
			// Проверяем, что handler был вызван с правильными данными
			if payload != "test data" {
				t.Errorf("expected payload 'test data', got '%s'", payload)
			}
			if headers["test-header"] != "test-value" {
				t.Errorf("expected header 'test-header'='test-value', got '%s'", headers["test-header"])
			}
			handlerCalled <- true
		}

		// Запускаем ConsumeMessage в горутине
		done := make(chan bool, 1)
		go func() {
			err := ConsumeMessage[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Отправляем сообщение в канал
		go func() {
			msg := &mocks.MockDelivery{
				Bd: []byte(`"test data"`),
				Hdrs: map[string]interface{}{
					"test-header": "test-value",
				},
			}
			deliveryCh <- msg
		}()

		// Ждем, пока handler будет вызван
		select {
		case <-handlerCalled:
			// OK - handler был вызван
		case <-time.After(3 * time.Second):
			t.Errorf("handler was not called in time")
		}

		// Закрываем канал, чтобы завершить цикл
		close(deliveryCh)

		// Ждем завершения горутины
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})

	t.Run("shutdown_during_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Запускаем ConsumeMessage в горутине
		done := make(chan bool, 1)
		go func() {
			handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
			err := ConsumeMessage[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Инициируем shutdown клиента
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancelShutdown()

		go func() {
			client.Shutdown(shutdownCtx)
		}()

		// Ждем завершения
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})

	t.Run("invalid_payload_during_consume", func(t *testing.T) {
		// Сохраняем оригинальные функции
		originalConsumeFunc := broker_service.ConsumeFunc
		originalQosFunc := broker_service.QosFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
			broker_service.QosFunc = originalQosFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsSubscribe = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Создаем канал для сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем функции для успешной работы
		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		broker_service.QosFunc = func(ch domain.IAMQPChannel) broker_service.QosType {
			return func(prefetchCount, prefetchSize int, global bool) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQConsumeChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Запускаем ConsumeMessage в горутине
		done := make(chan bool, 1)
		go func() {
			handler := func(ctx ibroker.ConsumeContext, payload string, headers map[string]string) {}
			err := ConsumeMessage[string](ch, context.Background(), handler)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
			done <- true
		}()

		// Ждем немного, чтобы горутина запустилась
		time.Sleep(10 * time.Millisecond)

		// Отправляем сообщение с невалидным JSON и заголовками
		go func() {
			time.Sleep(20 * time.Millisecond)
			msg := &mocks.MockDelivery{
				Bd: []byte("invalid json"),
				Hdrs: map[string]interface{}{
					"header1": "value1",
					"header2": 123,
					"header3": true,
					"header4": []string{"a", "b", "c"},
				},
			}
			deliveryCh <- msg
		}()

		// Ждем завершения
		select {
		case <-done:
			// OK
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})
}
