package broker_rmq

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"broker_client/internal/rabbitmq/domain"

	"broker_client/internal/rabbitmq/broker_service"

	ibroker "broker_client/pkg/ibroker_interface"
)

/*
@brief Начинает потребление RPC сообщений с возможностью отправки ответа
Реализует подписку на RPC сообщения с возможностью отправки ответа отправителю.
Функция создает горутины для обработки сообщений с ограничением по количеству через семафор.
Поддерживает graceful shutdown и корректное завершение обработки при закрытии клиента.
@param channel Канал для потребления сообщений
@param ctx Контекст для передачи логгера и управления отменой
@param handler Обработчик сообщений с возможностью отправки ответа
@return error Ошибка при подписке на сообщения
@note Создает горутины для обработки сообщений с ограничением по количеству через семафор
@warning Блокирующие операции в обработчике могут замедлить обработку других сообщений
*/
func ConsumeMessageResponse[PayloadType any](channel ibroker.IBrokerClientConsumeChannel, ctx context.Context, handler ibroker.ConsumeHandlerResponse[PayloadType]) error {
	if channel == nil {
		return fmt.Errorf("channel is nil - cannot consume")
	}

	// 1) Получаем интерфейс клиента и преобразуем его к конкретному типу, чтобы достать модели
	client, ok := channel.Client().(*broker_service.RabbitMQClient)
	if !ok {
		return fmt.Errorf("invalid client type, expected *RabbitMQClient")
	}

	// Запрещаем старт новых потребителей, если идёт shutdown
	if client.IsShuttingDown() {
		return fmt.Errorf("client is shutting down - cannot start consumer")
	}

	// 2) Проводим канал к конкретной реализации, чтобы получить amqp.Channel
	consume_channel, ok := channel.(*broker_service.RabbitMQConsumeChannel)
	if !ok {
		return fmt.Errorf("channel is not *broker_service.RabbitMQConsumeChannel")
	}
	amqp_ch := consume_channel.Ch

	event_type := consume_channel.EventType

	// 3) Проверим, что событие разрешено для чтения
	event_spec, ok := client.EventsSubscribe[string(event_type)]
	if !ok {
		return fmt.Errorf("event %s not found in Subscribes", event_type)
	}

	fmt.Printf("[INFO][ConsumeMessageResponse][%s] Starting to Consume Response request. Event=%s\n", time.Now().Format("2006-01-02 15:04:05"), event_type)

	// 4) Берём имя очереди на которую подписываемся и подписываемся
	queue_name := event_spec.Queue

	if event_spec.ConsumerPrefetch != nil {
		if err := broker_service.QosFunc(amqp_ch)(*event_spec.ConsumerPrefetch, 0, false); err != nil {
			return fmt.Errorf("qos failed: %w", err)
		}
	}

	msgs, err := broker_service.ConsumeFunc(amqp_ch)(
		queue_name,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("consume failed: %w", err)
	}

	max_workers := 50
	if event_spec.ConsumerPrefetch != nil && *event_spec.ConsumerPrefetch > 0 {
		max_workers = int(*event_spec.ConsumerPrefetch)
	}

	semaphore := make(chan struct{}, max_workers)

	// Отслеживаем внешнюю горутину, которая перебирает сообщения
	client.AddTask()
	go func() {
		defer client.DoneTask()

		for {
			select {
			case msg, ok := <-msgs:
				if !ok {
					// Канал закрыт, выходим из цикла
					return
				}

				semaphore <- struct{}{}

				// каждый обработчик будем отслеживать как задачу
				client.AddTask()
				go func(delivery domain.IAMQPDelivery) {
					defer func() {
						<-semaphore
						client.DoneTask()
					}()

					// ----- Заголовки в удобный формат -----
					headers := make(map[string]string)
					for k, v := range delivery.Headers() {
						headers[k] = fmt.Sprint(v)
					}

					// ----- Создаем контекст-обёртку для ack/nack/reject -----
					base_ctx := &broker_service.RabbitMQConsumeContext{
						Context:    ctx,
						Ch:         amqp_ch,
						Delivery:   delivery,
						EventSpec:  event_spec,
						ClientData: consume_channel.ClientData,
					}

					consume_ctx := broker_service.NewConsumeContextResponse(base_ctx)

					// ----- Обработка декодирования -----
					var payload PayloadType
					if err := json.Unmarshal(delivery.Body(), &payload); err != nil {
						fmt.Printf("[ERROR][ConsumeMessageResponse][%s] Invalid payload for event %s: %v\n", time.Now().Format("2006-01-02 15:04:05"), event_type, err)

						consume_ctx.Reject()
						return
					}

					// ----- Запуск handler -----
					handler(consume_ctx, payload, headers)
				}(msg)

			case <-client.ShutdownContext().Done():
				fmt.Printf("[INFO][ConsumeMessageResponse][%s] shutdownCtx canceled, stopping message loop\n", time.Now().Format("2006-01-02 15:04:05"))
				return
			}
		}
	}()

	return nil
}

/*
@brief Начинает потребление fire-and-forget сообщений без возможности отправки ответа
Реализует подписку на асинхронные сообщения без возможности отправки ответа отправителю.
Функция создает горутины для обработки сообщений с ограничением по количеству через семафор.
Поддерживает graceful shutdown и корректное завершение обработки при закрытии клиента.
@param channel Канал для потребления сообщений
@param ctx Контекст для передачи логгера и управления отменой
@param handler Обработчик сообщений без возможности отправки ответа
@return error Ошибка при подписке на сообщения
@note Создает горутины для обработки сообщений с ограничением по количеству через семафор
@warning Блокирующие операции в обработчике могут замедлить обработку других сообщений
*/
func ConsumeMessage[PayloadType any](channel ibroker.IBrokerClientConsumeChannel, ctx context.Context, handler ibroker.ConsumeHandler[PayloadType]) error {
	if channel == nil {
		return fmt.Errorf("channel is nil - cannot consume")
	}

	// 1) Получаем интерфейс клиента и преобразуем его к конкретному типу, чтобы достать модели
	client, ok := channel.Client().(*broker_service.RabbitMQClient)
	if !ok {
		return fmt.Errorf("invalid client type, expected *RabbitMQClient")
	}

	// Запрещаем старт новых потребителей, если идёт shutdown
	if client.IsShuttingDown() {
		return fmt.Errorf("client is shutting down - cannot start consumer")
	}

	// 2) Проводим канал к конкретной реализации, чтобы получить amqp.Channel
	consume_channel, ok := channel.(*broker_service.RabbitMQConsumeChannel)
	if !ok {
		return fmt.Errorf("channel is not *broker_service.RabbitMQConsumeChannel")
	}
	amqp_ch := consume_channel.Ch

	event_type := consume_channel.EventType

	// 3) Проверим, что событие разрешено для чтения
	event_spec, ok := client.EventsSubscribe[string(event_type)]
	if !ok {
		return fmt.Errorf("event %s not found in Subscribes", event_type)
	}

	fmt.Printf("[INFO][ConsumeMessage][%s] Starting to Consume Response request. Event=%s\n", time.Now().Format("2006-01-02 15:04:05"), event_type)

	// 4) Берём имя очереди на которую подписываемся и подписываемся
	queue_name := event_spec.Queue

	if event_spec.ConsumerPrefetch != nil {
		if err := broker_service.QosFunc(amqp_ch)(*event_spec.ConsumerPrefetch, 0, false); err != nil {
			return fmt.Errorf("qos failed: %w", err)
		}
	}

	msgs, err := broker_service.ConsumeFunc(amqp_ch)(
		queue_name,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("consume failed: %w", err)
	}

	max_workers := 50
	if event_spec.ConsumerPrefetch != nil && *event_spec.ConsumerPrefetch > 0 {
		max_workers = int(*event_spec.ConsumerPrefetch)
	}
	semaphore := make(chan struct{}, max_workers)

	// Отслеживаем внешнюю горутину, которая перебирает сообщения
	client.AddTask()
	go func() {
		defer client.DoneTask()

		for {
			select {
			case msg, ok := <-msgs:
				if !ok {
					// Канал закрыт, выходим из цикла
					return
				}

				semaphore <- struct{}{}

				// каждый обработчик будем отслеживать как задачу
				client.AddTask()
				go func(delivery domain.IAMQPDelivery) {
					defer func() {
						<-semaphore
						client.DoneTask()
					}()

					// ----- Заголовки в удобный формат -----
					headers := make(map[string]string)
					for k, v := range delivery.Headers() {
						headers[k] = fmt.Sprint(v)
					}

					// ----- Создаем контекст-обёртку для ack/nack/reject -----
					base_ctx := &broker_service.RabbitMQConsumeContext{
						Context:    ctx,
						Ch:         amqp_ch,
						Delivery:   delivery,
						EventSpec:  event_spec,
						ClientData: consume_channel.ClientData,
					}

					consume_ctx := broker_service.NewConsumeContext(base_ctx)

					// ----- Обработка декодирования -----
					var payload PayloadType
					if err := json.Unmarshal(delivery.Body(), &payload); err != nil {
						fmt.Printf("[ERROR][ConsumeMessageResponse][%s] Invalid payload for event %s: %v\n", time.Now().Format("2006-01-02 15:04:05"), event_type, err)

						consume_ctx.Reject()
						return
					}

					// ----- Запуск handler -----
					handler(consume_ctx, payload, headers)
				}(msg)

			case <-client.ShutdownContext().Done():
				fmt.Printf("[INFO][ConsumeMessageResponse][%s] shutdownCtx canceled, stopping message loop\n", time.Now().Format("2006-01-02 15:04:05"))
				return
			}
		}
	}()

	return nil
}
