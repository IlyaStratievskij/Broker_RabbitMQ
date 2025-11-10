package broker_rmq

import (
	"context"
	"errors"
	"fmt"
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

type invalidChannel struct{}

func (p *invalidChannel) Client() ibroker.IBrokerClient {
	return nil
}

func (p *invalidChannel) Close() error {
	return nil
}

// mock produce channel
type mockProduceChannel struct {
	client *broker_service.RabbitMQClient
}

func (p *mockProduceChannel) Client() ibroker.IBrokerClient {
	return p.client
}

func (p *mockProduceChannel) Close() error {
	return nil
}

func TestSendMessageResponse(t *testing.T) {
	t.Run("nil client", func(t *testing.T) {
		_, err := SendMessageResponse[string, map[string]interface{}](nil, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "channel is nil - cannot produce" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("invalid client type", func(t *testing.T) {
		ch := &invalidChannel{}
		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "invalid client type, expected *RabbitMQClient" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("client shutting down", func(t *testing.T) {
		cl := &broker_service.RabbitMQClient{}
		cl.SetShuttingDown(true)
		ch := &broker_service.RabbitMQProduceChannel{ClientData: cl}
		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "client is shutting down - cannot publish message" {
			t.Fatalf("unexpected error: %v", err)
		}
		cl.SetShuttingDown(false)
	})

	t.Run("channel is not *broker_service.RabbitMQProduceChannel", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{}

		// создаём экземпляр
		fch := &mockProduceChannel{client: client}

		body, err := SendMessageResponse[string, map[string]interface{}](fch, context.Background(), "data", nil, time.Second)
		if body != nil {
			t.Errorf("expected nil body, got %v", body)
		}
		if err == nil || err.Error() != "channel is not *broker_service.RabbitMQProduceChannel" {
			t.Errorf("expected 'channel is not *broker_service.RabbitMQProduceChannel', got %v", err)
		}
	})

	t.Run("event not found", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"other": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "event 'evt' not found in Publishes for this service" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("queues defined", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "no queues defined in config" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("queue not found", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"other": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "queue 'q' not found in config" {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("marshal payload fails", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
			},
		}
		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// создаём payload, который нельзя маршалить в JSON
		type badPayload struct {
			F func() // функции не сериализуются в JSON
		}
		bad := badPayload{F: func() {}}

		_, err := SendMessageResponse[badPayload, map[string]interface{}](ch, context.Background(), bad, nil, time.Second)
		if err == nil || !contains(err.Error(), "marshal payload") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("reply queue not found", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"evt": {Queue: "q", ReplyToQueue: nil}, // ReplyToQueue равен nil
			},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "reply queue not found" {
			t.Errorf("expected 'reply queue not found', got %v", err)
		}
	})

	t.Run("publish fail", func(t *testing.T) {
		mock_ch := &mocks.MockAMQPChannel{PublishErr: errors.New("pubfail")}
		client := &broker_service.RabbitMQClient{
			Models: &models.Config{
				Queues: map[string]models.QueueSpec{
					"q": {Exchange: "ex", RoutingKey: "rk"},
				},
			},
			EventsPublish: map[string]models.EventType{
				"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
			},
		}

		headers := map[string]string{"x-test": "true"}

		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}
		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", headers, time.Second)
		if err == nil || !contains(err.Error(), "publish failed: pubfail") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("timeout waiting for response", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем мок соединения, который возвращает ошибку при создании канала
		mock_conn := &mocks.MockAMQPConnection{Err: errors.New("connection failed")}
		client.Conn = mock_conn

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		// Используем очень короткий таймаут
		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, 1*time.Millisecond)
		if err == nil || !contains(err.Error(), "timeot waiting for response to evt") {
			t.Errorf("expected 'timeot waiting for response to evt', got %v", err)
		}
	})

	t.Run("client shutdown during response wait", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем мок соединения, который возвращает ошибку при создании канала
		mock_conn := &mocks.MockAMQPConnection{Err: errors.New("connection failed")}
		client.Conn = mock_conn

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}
		// Запускаем SendMessageResponse в горутине
		resultCh := make(chan error, 1)
		go func() {
			_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, 2*time.Second)
			resultCh <- err
		}()

		// Ждем немного, чтобы SendMessageResponse начал ожидание ответа
		time.Sleep(50 * time.Millisecond)

		// Инициируем shutdown клиента
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancelShutdown()

		go func() {
			client.Shutdown(shutdownCtx)
		}()

		// Ждем результат
		select {
		case err := <-resultCh:
			if err == nil || err.Error() != "client is shutting down" {
				t.Errorf("expected 'client is shutting down', got %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("test timed out")
		}
	})

	t.Run("nil response from waitingChan", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем канал для доставки сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем ConsumeFunc для возврата нашего канала
		originalConsumeFunc := broker_service.ConsumeFunc
		defer func() {
			broker_service.ConsumeFunc = originalConsumeFunc
		}()

		broker_service.ConsumeFunc = func(ch domain.IAMQPChannel) broker_service.ConsumeType {
			return func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
				return deliveryCh, nil
			}
		}

		// Создаем канал через NewProduceChannel для запуска горутины
		mock_ch := &mocks.MockAMQPChannel{}
		mock_reply_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			ReplyCh:              mock_reply_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		// Мокаем PublishFunc для успешной публикации
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		broker_service.PublishFunc = func(amqpCh domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				// Симулируем отправку nil ответа напрямую в waitingChan
				go func() {
					time.Sleep(10 * time.Millisecond)
					// Получаем waitingChan и отправляем nil напрямую
					// Используем переменную ch из внешнего scope (RabbitMQProduceChannel)
					ch.AnsweringChannelsMutex.RLock()
					answer_ch, exists := ch.AnsweringChannelsMap[msg.CorrelationId]
					ch.AnsweringChannelsMutex.RUnlock()
					if exists {
						answer_ch <- nil
					}
				}()
				return nil
			}
		}

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || err.Error() != "received nil response" {
			t.Errorf("expected 'received nil response', got %v", err)
		}
	})

	t.Run("error response with message from waitingChan", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем канал для доставки сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем PublishFunc для успешной публикации
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		broker_service.PublishFunc = func(ch domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				// Симулируем отправку ошибки с сообщением через канал доставки
				go func() {
					time.Sleep(10 * time.Millisecond)
					// Создаем мок сообщения с ошибкой в заголовках
					delivery := &mocks.MockDelivery{
						CorrId: msg.CorrelationId,
						Hdrs: amqp.Table{
							"x-response-status": "failed",
						},
						Bd: []byte(`{"error": "validation failed", "message": "invalid input data"}`),
					}
					deliveryCh <- delivery
				}()
				return nil
			}
		}

		// Создаем канал через NewProduceChannel для запуска горутины
		mock_ch := &mocks.MockAMQPChannel{}
		mock_reply_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			ReplyCh:              mock_reply_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		// Запускаем горутину вручную для обработки ответов
		go func() {
			//lint:ignore S1000 // for range не подходит здесь из-за обработки закрытия канала
			for {
				select {
				case msg, ok := <-deliveryCh:
					if !ok {
						return
					}
					correlation_id := msg.CorrelationId()
					if correlation_id == "" {
						msg.Ack(false)
						continue
					}

					ch.AnsweringChannelsMutex.RLock()
					answer_ch, exists := ch.AnsweringChannelsMap[correlation_id]
					ch.AnsweringChannelsMutex.RUnlock()
					if !exists {
						msg.Ack(false)
						continue
					}

					headers := msg.Headers()
					var response_data any

					if headers != nil {
						if status, exists := headers["x-response-status"]; exists {
							status_str := fmt.Sprint(status)
							if status_str == "failed" || status_str == "error" {
								errorResponse := map[string]any{
									"error":          "message processing failed",
									"status":         status_str,
									"correlation_id": correlation_id,
									"message":        string(msg.Body()),
								}
								response_data = errorResponse
							} else {
								response_data = msg.Body()
							}
						} else {
							response_data = msg.Body()
						}
					} else {
						response_data = msg.Body()
					}

					select {
					case answer_ch <- response_data:
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					case <-time.After(5 * time.Second):
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					}
				}
			}
		}()

		_, err := SendMessageResponse[string, map[string]interface{}](ch, context.Background(), "data", nil, time.Second)
		if err == nil || !contains(err.Error(), "error: message processing failed") {
			t.Errorf("expected 'error: message processing failed' error, got %v", err)
		}
	})

	t.Run("unmarshal error from waitingChan", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем канал для доставки сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем PublishFunc для успешной публикации
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		broker_service.PublishFunc = func(ch domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				// Симулируем отправку невалидного JSON через канал доставки
				go func() {
					time.Sleep(10 * time.Millisecond)
					// Создаем мок сообщения с невалидным JSON
					delivery := &mocks.MockDelivery{
						CorrId: msg.CorrelationId,
						Hdrs: amqp.Table{
							"x-response-status": "ok",
						},
						Bd: []byte(`{"result": "success", "data": "test data"`), // Отсутствует закрывающая скобка
					}
					deliveryCh <- delivery
				}()
				return nil
			}
		}

		// Создаем канал через NewProduceChannel для запуска горутины
		mock_ch := &mocks.MockAMQPChannel{}
		mock_reply_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			ReplyCh:              mock_reply_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		// Запускаем горутину вручную для обработки ответов
		go func() {
			//lint:ignore S1000 // for range не подходит здесь из-за обработки закрытия канала
			for {
				select {
				case msg, ok := <-deliveryCh:
					if !ok {
						return
					}
					correlation_id := msg.CorrelationId()
					if correlation_id == "" {
						msg.Ack(false)
						continue
					}

					ch.AnsweringChannelsMutex.RLock()
					answer_ch, exists := ch.AnsweringChannelsMap[correlation_id]
					ch.AnsweringChannelsMutex.RUnlock()
					if !exists {
						msg.Ack(false)
						continue
					}

					headers := msg.Headers()
					var response_data any

					if headers != nil {
						if status, exists := headers["x-response-status"]; exists {
							status_str := fmt.Sprint(status)
							if status_str == "failed" || status_str == "error" {
								errorResponse := map[string]any{
									"error":          "message processing failed",
									"status":         status_str,
									"correlation_id": correlation_id,
									"message":        string(msg.Body()),
								}
								response_data = errorResponse
							} else {
								response_data = msg.Body()
							}
						} else {
							response_data = msg.Body()
						}
					} else {
						response_data = msg.Body()
					}

					select {
					case answer_ch <- response_data:
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					case <-time.After(5 * time.Second):
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					}
				}
			}
		}()

		// Определяем тип ответа
		type ResponseType struct {
			Result string `json:"result"`
			Data   string `json:"data"`
		}

		_, err := SendMessageResponse[string, ResponseType](ch, context.Background(), "data", nil, time.Second)
		if err == nil || !contains(err.Error(), "failed to unmurshal response") {
			t.Errorf("expected 'failed to unmurshal response' error, got %v", err)
		}
	})

	t.Run("successful response from waitingChan", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q", ReplyToQueue: ptr("reply")},
		}

		// Создаем канал для доставки сообщений
		deliveryCh := make(chan domain.IAMQPDelivery, 1)

		// Мокаем PublishFunc для успешной публикации
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		broker_service.PublishFunc = func(ch domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				// Симулируем отправку успешного ответа через канал доставки
				go func() {
					time.Sleep(10 * time.Millisecond)
					// Создаем мок сообщения с успешным ответом
					delivery := &mocks.MockDelivery{
						CorrId: msg.CorrelationId,
						Hdrs: amqp.Table{
							"x-response-status": "ok",
						},
						Bd: []byte(`{"result": "success", "data": "test data"}`),
					}
					deliveryCh <- delivery
				}()
				return nil
			}
		}

		// Создаем канал через NewProduceChannel для запуска горутины
		mock_ch := &mocks.MockAMQPChannel{}
		mock_reply_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			ReplyCh:              mock_reply_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		// Запускаем горутину вручную для обработки ответов
		go func() {
			//lint:ignore S1000 // for range не подходит здесь из-за обработки закрытия канала
			for {
				select {
				case msg, ok := <-deliveryCh:
					if !ok {
						return
					}
					correlation_id := msg.CorrelationId()
					if correlation_id == "" {
						msg.Ack(false)
						continue
					}

					ch.AnsweringChannelsMutex.RLock()
					answer_ch, exists := ch.AnsweringChannelsMap[correlation_id]
					ch.AnsweringChannelsMutex.RUnlock()
					if !exists {
						msg.Ack(false)
						continue
					}

					headers := msg.Headers()
					var response_data any

					if headers != nil {
						if status, exists := headers["x-response-status"]; exists {
							status_str := fmt.Sprint(status)
							if status_str == "failed" || status_str == "error" {
								errorResponse := map[string]any{
									"error":          "message processing failed",
									"status":         status_str,
									"correlation_id": correlation_id,
									"message":        string(msg.Body()),
								}
								response_data = errorResponse
							} else {
								response_data = msg.Body()
							}
						} else {
							response_data = msg.Body()
						}
					} else {
						response_data = msg.Body()
					}

					select {
					case answer_ch <- response_data:
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					case <-time.After(5 * time.Second):
						msg.Ack(false)
						ch.AnsweringChannelsMutex.Lock()
						delete(ch.AnsweringChannelsMap, correlation_id)
						ch.AnsweringChannelsMutex.Unlock()
					}
				}
			}
		}()

		// Определяем тип ответа
		type ResponseType struct {
			Result string `json:"result"`
			Data   string `json:"data"`
		}

		result, err := SendMessageResponse[string, ResponseType](ch, context.Background(), "data", nil, time.Second)
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		if result == nil {
			t.Errorf("expected non-nil result")
		}
	})
}

func TestSendMessage(t *testing.T) {
	t.Run("nil_client", func(t *testing.T) {
		err := SendMessage[string](nil, context.Background(), "data", nil)
		if err == nil || err.Error() != "channel is nil - cannot produce" {
			t.Errorf("expected 'channel is nil - cannot produce', got %v", err)
		}
	})

	t.Run("invalid_client_type", func(t *testing.T) {
		ch := &invalidChannel{}
		err := SendMessage[string](ch, context.Background(), "data", nil)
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
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Устанавливаем флаг shutting down
		client.SetShuttingDown(true)

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		err := SendMessage[string](ch, context.Background(), "data", nil)
		if err == nil || err.Error() != "client is shutting down - cannot publish message" {
			t.Errorf("expected 'client is shutting down - cannot publish message', got %v", err)
		}
	})

	t.Run("channel is not *broker_service.RabbitMQProduceChannel", func(t *testing.T) {
		client := &broker_service.RabbitMQClient{}

		// создаём экземпляр
		fch := &mockProduceChannel{client: client}

		err := SendMessage[string](fch, context.Background(), "data", nil)
		if err == nil || err.Error() != "channel is not *broker_service.RabbitMQProduceChannel" {
			t.Errorf("expected 'channel is not *broker_service.RabbitMQProduceChannel', got %v", err)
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
		client.EventsPublish = map[string]models.EventType{
			"other": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		err := SendMessage[string](ch, context.Background(), "data", nil)
		if err == nil || err.Error() != "event 'evt' not found in Publishes for this service" {
			t.Errorf("expected 'event 'evt' not found in Publishes for this service', got %v", err)
		}
	})

	t.Run("queue_not_found", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"other": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		err := SendMessage[string](ch, context.Background(), "data", nil)
		if err == nil || err.Error() != "queue 'q' not found in config" {
			t.Errorf("expected 'queue 'q' not found in config', got %v", err)
		}
	})

	t.Run("marshal_payload_fails", func(t *testing.T) {
		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		// Используем канал, который нельзя сериализовать
		err := SendMessage[chan int](ch, context.Background(), make(chan int), nil)
		if err == nil || !contains(err.Error(), "marshal payload:") {
			t.Errorf("expected 'marshal payload:' error, got %v", err)
		}
	})

	t.Run("publish_fail", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Мокаем publishFunc для возврата ошибки
		broker_service.PublishFunc = func(ch domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				return errors.New("publish failed")
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData: client,
			Ch:         mock_ch,
			EventType:  "evt",
		}

		err := SendMessage[string](ch, context.Background(), "data", nil)
		if err == nil || !contains(err.Error(), "publish failed: publish failed") {
			t.Errorf("expected 'publish failed: publish failed', got %v", err)
		}
	})

	t.Run("successful_send", func(t *testing.T) {
		// Сохраняем оригинальную функцию
		originalPublishFunc := broker_service.PublishFunc
		defer func() {
			broker_service.PublishFunc = originalPublishFunc
		}()

		// Создаем клиент через конструктор
		baseClient := broker_service.NewRabbitMQClientInternal(nil, &models.Config{
			Queues: map[string]models.QueueSpec{
				"q": {Exchange: "ex", RoutingKey: "rk"},
			},
		})

		client := baseClient
		client.EventsPublish = map[string]models.EventType{
			"evt": {Queue: "q"},
		}

		// Мокаем publishFunc для успешной публикации
		broker_service.PublishFunc = func(ch domain.IAMQPChannel) broker_service.PublicType {
			return func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
				return nil
			}
		}

		mock_ch := &mocks.MockAMQPChannel{}
		ch := &broker_service.RabbitMQProduceChannel{
			ClientData:           client,
			Ch:                   mock_ch,
			EventType:            "evt",
			AnsweringChannelsMap: make(map[string]chan any),
		}

		err := SendMessage[string](ch, context.Background(), "data", map[string]string{"header": "value"})
		if err != nil {
			t.Errorf("unexpected error: %v", err)
		}
	})
}

func ptr(s string) *string { return &s }
