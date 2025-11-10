package broker_rmq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	ibroker "broker_client/pkg/ibroker_interface"

	"broker_client/internal/rabbitmq/broker_service"

	uuid "github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// func SendMessageResponseAsync[PayloadType any, PayloadTypeOut any](channel ibroker.IBrokerClientProduceChannel, ctx context.Context, event_type ibroker.EBrokerEventType, payload PayloadType, headers map[string]string, timeout time.Duration, handler func(*PayloadTypeOut) error) error {}

/*
@brief Отправляет сообщение и ожидает ответ в рамках RPC паттерна
Реализует синхронный RPC запрос с ожиданием ответа от обработчика.
Функция создает временный канал для получения ответа и ожидает сообщение с соответствующим correlation_id.
Поддерживает обработку ошибок и структурированных ответов от обработчика.
@param channel Канал для публикации сообщений
@param ctx Контекст для передачи логгера и управления отменой
@param payload Данные для отправки в типизированном виде
@param headers Дополнительные заголовки сообщения
@param timeout Таймаут ожидания ответа
@return *PayloadTypeOut Указатель на десериализованный ответ
@return error Ошибка при отправке или получении ответа
@note Создает временный канал для получения ответа и ожидает сообщение с соответствующим correlation_id
@warning Долгие операции обработчика могут привести к таймауту запроса
*/
func SendMessageResponse[PayloadType any, PayloadTypeOut any](channel ibroker.IBrokerClientProduceChannel, ctx context.Context, payload PayloadType, headers map[string]string, timeout time.Duration) (*PayloadTypeOut, error) {
	if channel == nil {
		return nil, fmt.Errorf("channel is nil - cannot produce")
	}
	// 1) Получаем интерфейс клиента и преобразуем его к конкретному типу, чтобы достать модели
	client, ok := channel.Client().(*broker_service.RabbitMQClient)
	if !ok {
		return nil, fmt.Errorf("invalid client type, expected *RabbitMQClient")
	}

	// Запрещаем публикацию новых сообщений во время shutdown
	if client.IsShuttingDown() {
		return nil, fmt.Errorf("client is shutting down - cannot publish message")
	}

	// 2) Проводим канал к конкретной реализации, чтобы получить amqp.Channel
	prod_channel, ok := channel.(*broker_service.RabbitMQProduceChannel)
	if !ok {
		return nil, fmt.Errorf("channel is not *broker_service.RabbitMQProduceChannel")
	}
	amqp_ch := prod_channel.Ch

	event_type := prod_channel.EventType

	// 3) Проверяем, что событие разрешено для публикации
	event_spec, ok := client.EventsPublish[string(event_type)]
	if !ok {
		return nil, fmt.Errorf("event '%s' not found in Publishes for this service", event_type)
	}

	fmt.Printf("[INFO][SendMessageResponse][%s] Starting to Send Response request. Event=%s\n", time.Now().Format("2006-01-02 15:04:05"), event_type)

	// 4) Берём имя очереди и её конфиг
	if len(client.Models.Queues) == 0 {
		return nil, fmt.Errorf("no queues defined in config")
	}
	queue_name := event_spec.Queue
	queue_spec, ok := client.Models.Queues[queue_name]
	if !ok {
		return nil, fmt.Errorf("queue '%s' not found in config", queue_name)
	}

	// 5) Сереализуем payload
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}

	// 6) Подготавливаем correlation_id
	correlation_id := uuid.New().String()

	// 7) Берём имя очереди ответных сообщений
	reply_queue_name := event_spec.ReplyToQueue
	if reply_queue_name == nil {
		return nil, fmt.Errorf("reply queue not found")
	}

	// 8) Публикуем сообщение в exchange/routing_key из queue_spec
	msg_headers := amqp.Table{}
	for k, v := range headers {
		msg_headers[k] = v
	}
	pub := amqp.Publishing{
		ContentType:   "application/json",
		CorrelationId: correlation_id,
		ReplyTo:       *reply_queue_name,
		Body:          body,
		Headers:       msg_headers,
	}

	time_ctx, cancel := context.WithTimeout(context.Background(), timeout) // Таймаут лучше ставить побольше, так как есть очереди повторных сообщений.
	defer cancel()

	if err := broker_service.PublishFunc(amqp_ch)(
		time_ctx,
		queue_spec.Exchange,
		queue_spec.RoutingKey,
		true, // mandatory, если false то если сообщение не соответствует ни одному биндингу, то RabbitMQ просто выкинет его
		false,
		pub,
	); err != nil {
		return nil, fmt.Errorf("publish failed: %w", err)
	}

	// 9) Создаём канал для ответа и регистрируем его
	waitingChan := make(chan any, 1)

	prod_channel.AnsweringChannelsMutex.Lock()
	prod_channel.AnsweringChannelsMap[correlation_id] = waitingChan
	prod_channel.AnsweringChannelsMutex.Unlock()
	defer func() {
		prod_channel.AnsweringChannelsMutex.Lock()
		delete(prod_channel.AnsweringChannelsMap, correlation_id)
		prod_channel.AnsweringChannelsMutex.Unlock()
	}()
	// fmt.Printf("[DEBUG] Created waiting channel for correlation_id: %s\n", correlation_id)
	// fmt.Printf("[DEBUG] AnsweringChannelsMap size: %d\n", len(client.AnsweringChannelsMap))

	// 9) Создаём consumer на очередь ответов
	// отслеживаем RPC поток как задачу, чтобы избежать гонки с shutdown
	client.AddTask()
	defer client.DoneTask()

	select {
	case <-time_ctx.Done():
		return nil, fmt.Errorf("timeot waiting for response to %s", event_type)
	case <-client.ShutdownContext().Done():
		return nil, fmt.Errorf("client is shutting down")
	case answer_payload := <-waitingChan:
		// Проверяем, что ответ не nil
		if answer_payload == nil {
			return nil, fmt.Errorf("received nil response")
		}

		// Проверяем, является ли ответ ошибкой
		if errorMap, ok := answer_payload.(map[string]interface{}); ok {
			if errorType, exists := errorMap["error"]; exists {
				// Это ошибка от обработчика сообщения
				errorMsg := fmt.Sprintf("%v", errorType)
				if msg, exists := errorMap["message"]; exists {
					errorMsg += fmt.Sprintf(" - %v", msg)
				}
				return nil, fmt.Errorf("error: %v", errorMsg)
			}
		}

		var answer PayloadTypeOut

		if err := json.Unmarshal(answer_payload.([]byte), &answer); err != nil {
			return nil, fmt.Errorf("failed to unmurshal response: %w", err)
		}
		return &answer, nil
	}
}

/*
@brief Отправляет сообщение без ожидания ответа (fire-and-forget)
Реализует асинхронную отправку сообщения без ожидания ответа от получателя.
Функция публикует сообщение в соответствующую очередь и не устанавливает correlation_id и reply_to.
Используется для событий, не требующих немедленного ответа или подтверждения обработки.
@param channel Канал для публикации сообщений
@param ctx Контекст для передачи логгера и управления отменой
@param payload Данные для отправки в типизированном виде
@param headers Дополнительные заголовки сообщения
@return error Ошибка при отправке сообщения
@note Не устанавливает CorrelationId и ReplyTo, так как ответ не ожидается
@warning Отсутствие подтверждения обработки может привести к потере сообщений
*/
func SendMessage[PayloadType any](channel ibroker.IBrokerClientProduceChannel, ctx context.Context, payload PayloadType, headers map[string]string) error {
	if channel == nil {
		return fmt.Errorf("channel is nil - cannot produce")
	}

	// 1) Получаем интерфейс клиента и преобразуем его к конкретному типу, чтобы достать модели
	client, ok := channel.Client().(*broker_service.RabbitMQClient)
	if !ok {
		return fmt.Errorf("invalid client type, expected *RabbitMQClient")
	}

	// Запрещаем публикацию новых сообщений во время shutdown
	if client.IsShuttingDown() {
		return fmt.Errorf("client is shutting down - cannot publish message")
	}

	// 2) Проводим канал к конкретной реализации, чтобы получить amqp.Channel
	prod_channel, ok := channel.(*broker_service.RabbitMQProduceChannel)
	if !ok {
		return fmt.Errorf("channel is not *broker_service.RabbitMQProduceChannel")
	}
	amqp_ch := prod_channel.Ch

	event_type := prod_channel.EventType

	// 3) Проверяем, что событие разрешено для публикации
	event_spec, ok := client.EventsPublish[string(event_type)]
	if !ok {
		return fmt.Errorf("event '%s' not found in Publishes for this service", event_type)
	}

	fmt.Printf("[INFO][SendMessage][%s] Starting to Send message (fire-and-forget). Event=%s\n", time.Now().Format("2006-01-02 15:04:05"), event_type)

	// 3) Берём имя очереди и её конфиг
	queue_name := event_spec.Queue
	queue_spec, ok := client.Models.Queues[queue_name]
	if !ok {
		return fmt.Errorf("queue '%s' not found in config", queue_name)
	}

	// 5) Сериализуем payload
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	// 6) Публикуем сообщение в exchange/routing_key из queue_spec
	msg_headers := amqp.Table{}
	for k, v := range headers {
		msg_headers[k] = v
	}
	pub := amqp.Publishing{
		ContentType: "application/json",
		Body:        body,
		Headers:     msg_headers,
		// НЕ устанавливаем CorrelationId и ReplyTo, так как не ожидаем ответа
	}

	// Публикуем с контекстом из параметра
	if err := broker_service.PublishFunc(amqp_ch)(
		ctx,
		queue_spec.Exchange,
		queue_spec.RoutingKey,
		true, // mandatory
		false,
		pub,
	); err != nil {
		return fmt.Errorf("publish failed: %w", err)
	}

	fmt.Printf("[INFO][SendMessage][%s] Message sent successfully (fire-and-forget). Event=%s\n", time.Now().Format("2006-01-02 15:04:05"), event_type)
	return nil
}
