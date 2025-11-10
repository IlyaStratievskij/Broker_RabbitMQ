package broker_service

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/models"
	ibroker_interface "broker_client/pkg/ibroker_interface"

	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Структура канала для подписки на сообщения и их обработки
Содержит AMQP канал и ссылку на клиент для доступа к конфигурации.
Структура обеспечивает инкапсуляцию канала потребления и связанных с ним данных.
Предоставляет методы для закрытия канала и доступа к клиенту брокера.
@param Ch AMQP канал для работы с брокером
@param ClientData Ссылка на клиент для доступа к конфигурации
@param EventType Тип события, для которого создан канал
@return RabbitMQConsumeChannel Структура канала потребления
@note Канал должен быть закрыт после завершения потребления сообщений
@warning Незакрытый канал может привести к утечкам ресурсов
*/
type RabbitMQConsumeChannel struct {
	Ch         domain.IAMQPChannel
	ClientData *RabbitMQClient
	EventType  ibroker_interface.EBrokerEventType
}

/*
@brief Закрывает AMQP канал для потребления сообщений
Выполняет корректное закрытие канала потребления и освобождение ресурсов.
Функция проверяет валидность канала и выполняет безопасное закрытие.
@return error Ошибка при закрытии канала или nil при успешном закрытии
@note Метод должен быть вызван для освобождения ресурсов
@warning Незакрытый канал может привести к утечкам ресурсов
*/
func (selfRMQConsumeChan *RabbitMQConsumeChannel) Close() error {
	if selfRMQConsumeChan == nil {
		return nil // fmt.Errorf("RabbitMQClient consumer is nil - broker connection failed")
	}
	if selfRMQConsumeChan.Ch == nil {
		return nil // fmt.Errorf("RabbitMQ consume-connection is nil - broker not available")
	}
	return selfRMQConsumeChan.Ch.Close()
}

/*
@brief Возвращает ссылку на клиент RabbitMQ
Предоставляет доступ к клиенту брокера для получения конфигурации и управления жизненным циклом.
Функция возвращает интерфейс клиента для обеспечения совместимости.
@return ibroker_interface.IBrokerClient Интерфейс клиента брокера
@note Метод используется для доступа к конфигурации и методам клиента
@warning Изменение клиента может повлиять на работу канала
*/
func (ch *RabbitMQConsumeChannel) Client() ibroker_interface.IBrokerClient {
	return ch.ClientData
}

/*
@brief Структура канала для отправки сообщений в брокер
Содержит AMQP канал и ссылку на клиент для доступа к конфигурации.
Структура обеспечивает инкапсуляцию канала публикации и связанных с ним данных.
Включает дополнительный канал для обработки ответов RPC запросов.
@param Ch AMQP канал для публикации сообщений
@param ReplyCh Дополнительный канал для обработки ответов RPC
@param ClientData Ссылка на клиент для доступа к конфигурации
@param EventType Тип события, для которого создан канал
@param AnsweringChannelsMap Карта каналов для ожидания ответов по correlation_id
@param AnsweringChannelsMutex Мьютекс для безопасного доступа к карте каналов
@return RabbitMQProduceChannel Структура канала публикации
@note Канал должен быть закрыт после завершения публикации сообщений
@warning Незакрытый канал может привести к утечкам ресурсов
*/
type RabbitMQProduceChannel struct {
	Ch                     domain.IAMQPChannel
	ReplyCh                domain.IAMQPChannel
	ClientData             *RabbitMQClient
	EventType              ibroker_interface.EBrokerEventType
	AnsweringChannelsMap   map[string]chan any
	AnsweringChannelsMutex sync.RWMutex
}

/*
@brief Закрывает AMQP канал для публикации сообщений
Выполняет корректное закрытие каналов публикации и обработки ответов.
Функция закрывает как основной канал публикации, так и канал для обработки ответов.
@return error Ошибка при закрытии каналов или nil при успешном закрытии
@note Метод должен быть вызван для освобождения ресурсов
@warning Незакрытые каналы могут привести к утечкам ресурсов
*/
func (selfRMQProduceChan *RabbitMQProduceChannel) Close() error {
	if selfRMQProduceChan == nil {
		return fmt.Errorf("RabbitMQClient producer is nil - broker connection failed")
	}
	if selfRMQProduceChan.Ch == nil {
		return fmt.Errorf("RabbitMQ produce-connection is nil - broker not available")
	}
	if selfRMQProduceChan.ReplyCh == nil {
		selfRMQProduceChan.Ch.Close()
		return fmt.Errorf("RabbitMQ consume-connection in produce is nil - broker not available")
	}
	selfRMQProduceChan.Ch.Close()
	selfRMQProduceChan.ReplyCh.Close()
	return nil
}

/*
@brief Возвращает ссылку на клиент RabbitMQ
Предоставляет доступ к клиенту брокера для получения конфигурации и управления жизненным циклом.
Функция возвращает интерфейс клиента для обеспечения совместимости.
@return ibroker_interface.IBrokerClient Интерфейс клиента брокера
@note Метод используется для доступа к конфигурации и методам клиента
@warning Изменение клиента может повлиять на работу канала
*/
func (ch *RabbitMQProduceChannel) Client() ibroker_interface.IBrokerClient {
	return ch.ClientData
}

/*
@brief Создает канал для потребления сообщений определенного типа события
Реализует интерфейс IBrokerClientConsumeChannel для создания каналов потребления.
Функция создает новый AMQP канал и настраивает его для потребления сообщений.
Поддерживает graceful shutdown и проверку состояния клиента.
@param event_type Тип события для создания канала потребления
@return ibroker_interface.IBrokerClientConsumeChannel Интерфейс канала потребления
@return error Ошибка при создании канала или если клиент завершает работу
@note Создает новый AMQP канал для потребления сообщений
@warning Канал должен быть закрыт после завершения потребления
*/
func (selfRMQConsumeChan *RabbitMQClient) NewConsumeChannel(event_type ibroker_interface.EBrokerEventType) (ibroker_interface.IBrokerClientConsumeChannel, error) {
	if selfRMQConsumeChan == nil {
		return nil, fmt.Errorf("RabbitMQClient consumer is nil - broker connection failed")
	}
	if selfRMQConsumeChan.Conn == nil {
		return nil, fmt.Errorf("RabbitMQ consume-connection is nil - broker not available")
	}

	// запрет на создание новых каналов, если начался shutdown
	if selfRMQConsumeChan.IsShuttingDown() {
		return nil, fmt.Errorf("client is shutting down - cannot create new consume channel")
	}

	ch, err := selfRMQConsumeChan.Conn.Channel()
	if err != nil {
		return nil, err
	}
	return &RabbitMQConsumeChannel{
		Ch:         ch,
		ClientData: selfRMQConsumeChan,
		EventType:  event_type,
	}, nil
}

/*
@brief Создает канал для публикации сообщений определенного типа события
Реализует интерфейс IBrokerClientProduceChannel для создания каналов публикации.
Функция создает новый AMQP канал и настраивает его для публикации сообщений.
Поддерживает graceful shutdown и проверку состояния клиента.
@param event_type Тип события для создания канала публикации
@return ibroker_interface.IBrokerClientProduceChannel Интерфейс канала публикации
@return error Ошибка при создании канала или если клиент завершает работу
@note Создает новый AMQP канал для публикации сообщений
@warning Канал должен быть закрыт после завершения публикации
*/
func (selfRMQProduceChan *RabbitMQClient) NewProduceChannel(event_type ibroker_interface.EBrokerEventType) (ibroker_interface.IBrokerClientProduceChannel, error) {
	if selfRMQProduceChan == nil {
		return nil, fmt.Errorf("RabbitMQClient producer is nil - broker connection failed")
	}
	if selfRMQProduceChan.Conn == nil {
		return nil, fmt.Errorf("RabbitMQ produce-connection is nil - broker not available")
	}

	// запрет на создание новых каналов, если начался shutdown
	if selfRMQProduceChan.IsShuttingDown() {
		return nil, fmt.Errorf("client is shutting down - cannot create new produce channel")
	}

	ch, err := selfRMQProduceChan.Conn.Channel()
	if err != nil {
		return nil, err
	}
	replyCh, _ := selfRMQProduceChan.Conn.Channel()
	ret := &RabbitMQProduceChannel{
		Ch:                     ch,
		ReplyCh:                replyCh,
		ClientData:             selfRMQProduceChan,
		EventType:              event_type,
		AnsweringChannelsMap:   make(map[string]chan any),
		AnsweringChannelsMutex: sync.RWMutex{},
	}

	event_spec, exists := selfRMQProduceChan.EventsPublish[string(event_type)]
	if !exists {
		ch.Close()
		replyCh.Close()
		return nil, fmt.Errorf("event %s not found in EventPublish", event_type)
	}

	if event_spec.ReplyToQueue == nil {
		ch.Close()
		replyCh.Close()
		return nil, fmt.Errorf("no reply queue configuration for event %s", event_type)
	}

	reply_queue := *event_spec.ReplyToQueue

	go func() {
		fmt.Printf("[DEBUG] Starting reply handler goroutine\n")
		defer func() {
			fmt.Printf("[DEBUG] Reply handler goroutine finished\n")
			// очистим все ожидающие каналы при завершении
			ret.AnsweringChannelsMutex.Lock()
			for _, ch := range ret.AnsweringChannelsMap {
				close(ch)
			}
			ret.AnsweringChannelsMutex.Unlock()
		}()

		msgs, err := ConsumeFunc(ret.ReplyCh)(
			reply_queue,
			"",
			false,
			false,
			false,
			false,
			nil,
		)
		if err != nil {
			fmt.Printf("[ERROR] Failed to consume reply queue %s: %v\n", reply_queue, err)
			return
		}
		fmt.Printf("[DEBUG] Successfully started consuming queue: %s\n", reply_queue)

		//lint:ignore S1000 // for range не подходит здесь из-за обработки закрытия канала
		for {
			select {
			case msg, ok := <-msgs:
				if !ok {
					// fmt.Printf("[DEBUG] Channel closed for queue: %s\n", queue_name)
					return // канал закрыт
				}
				// fmt.Printf("[DEBUG] Received message in queue %s with correlation_id: %s\n", queue_name, msg.CorrelationId())

				correlation_id := msg.CorrelationId()
				if correlation_id == "" {
					msg.Ack(false)
					continue
				}

				ret.AnsweringChannelsMutex.RLock()
				answer_ch, exists := ret.AnsweringChannelsMap[correlation_id]
				ret.AnsweringChannelsMutex.RUnlock()
				if !exists {
					// fmt.Printf("[DEBUG] No waiting channel for correlation_id: %s\n", correlation_id)
					msg.Ack(false) // не ожидающего запроса
					continue
				}

				headers := msg.Headers()
				var response_data any

				if headers != nil {
					if status, exists := headers["x-response-status"]; exists {
						status_str := fmt.Sprint(status)
						// fmt.Printf("[DEBUG] Response status: %s for correlation_id: %s\n", status_str, correlation_id)

						if status_str == "failed" || status_str == "error" {
							// Это ошибка, создаем структурированный ответ об ошибке
							errorResponse := map[string]any{
								"error":          "message processing failed",
								"status":         status_str,
								"correlation_id": correlation_id,
								"message":        string(msg.Body()),
							}
							response_data = errorResponse
							// fmt.Printf("[ERROR] Received error response for correlation_id: %s, status: %s\n", correlation_id, status_str)
						} else {
							// Успешный ответ
							response_data = msg.Body()
						}
					} else {
						response_data = msg.Body()
					}
				} else {
					response_data = msg.Body()
				}

				// fmt.Printf("[DEBUG] Found waiting channel for correlation_id: %s\n", correlation_id)
				select {
				case answer_ch <- response_data:
					// fmt.Printf("[DEBUG] Sent response for correlation_id: %s\n", correlation_id)
					msg.Ack(false)
					ret.AnsweringChannelsMutex.Lock()
					delete(ret.AnsweringChannelsMap, correlation_id)
					ret.AnsweringChannelsMutex.Unlock()
				case <-time.After(5 * time.Second):
					// fmt.Printf("[DEBUG] Timeout sending response for correlation_id: %s\n", correlation_id)
					// Таймаут - возможно канал заблокирован
					msg.Ack(false)
					ret.AnsweringChannelsMutex.Lock()
					delete(ret.AnsweringChannelsMap, correlation_id)
					ret.AnsweringChannelsMutex.Unlock()
				}
			}
		}
	}()

	return ret, nil
}

/*
@brief Контекст для обработки доставленных сообщений
Содержит всю необходимую информацию для обработки сообщения: канал, доставку, спецификацию события и клиент.
Встраивает context.Context для поддержки передачи логгера через контекст.
Структура используется как базовая для создания контекстов ConsumeContext и ConsumeContextResponse.
@param Context Встроенный контекст для передачи логгера и управления отменой
@param Ch AMQP канал для работы с брокером
@param Delivery Доставленное сообщение с данными и метаданными
@param EventSpec Спецификация события с настройками обработки
@param ClientData Ссылка на клиент для доступа к конфигурации
@return RabbitMQConsumeContext Структура контекста для обработки сообщений
@note Используется как базовая структура для создания контекстов ConsumeContext и ConsumeContextResponse
@warning Контекст должен содержать валидные данные для корректной обработки
*/
type RabbitMQConsumeContext struct {
	context.Context
	Ch         domain.IAMQPChannel
	Delivery   domain.IAMQPDelivery
	EventSpec  models.EventType
	ClientData *RabbitMQClient
}

// ----- Обертки-адаптеры для реализации разных интерфейсов -----

/*
@brief Обертка для fire-and-forget обработки сообщений
Реализует интерфейс ConsumeContext для обработки сообщений без отправки ответа.
Структура встраивает RabbitMQConsumeContext и предоставляет методы для подтверждения, отклонения и окончательного отклонения сообщений.
@param RabbitMQConsumeContext Встроенный базовый контекст с данными о сообщении и канале
@return consumeContext Структура обертки для fire-and-forget обработки
@note Реализует интерфейс ConsumeContext для обеспечения совместимости
@warning Все методы должны вызываться для каждого полученного сообщения
*/
type consumeContext struct {
	*RabbitMQConsumeContext
}

/*
@brief Обертка для RPC обработки сообщений
Реализует интерфейс ConsumeContextResponse для обработки сообщений с возможностью отправки ответа.
Структура встраивает RabbitMQConsumeContext и предоставляет методы для подтверждения с ответом, отклонения с retry и окончательного отклонения.
@param RabbitMQConsumeContext Встроенный базовый контекст с данными о сообщении и канале
@return consumeContextResponse Структура обертки для RPC обработки
@note Реализует интерфейс ConsumeContextResponse для обеспечения совместимости
@warning Все методы должны вызываться для каждого полученного сообщения
*/
type consumeContextResponse struct {
	*RabbitMQConsumeContext
}

// ----- Фабричные функции для создания оберток -----

/*
@brief Фабричная функция для создания контекста fire-and-forget сообщений
Создает обертку над базовым контекстом RabbitMQ для fire-and-forget обработки.
Функция обеспечивает преобразование внутреннего контекста в публичный интерфейс.
@param base Базовый контекст RabbitMQ с данными о сообщении и канале
@return ibroker_interface.ConsumeContext Интерфейс контекста для fire-and-forget обработки
@note Создает обертку для обеспечения совместимости с интерфейсом
@warning Базовый контекст должен быть валидным для корректной работы
*/
func NewConsumeContext(base *RabbitMQConsumeContext) ibroker_interface.ConsumeContext {
	return &consumeContext{RabbitMQConsumeContext: base}
}

/*
@brief Фабричная функция для создания контекста RPC сообщений
Создает обертку над базовым контекстом RabbitMQ для RPC обработки с возможностью отправки ответа.
Функция обеспечивает преобразование внутреннего контекста в публичный интерфейс.
@param base Базовый контекст RabbitMQ с данными о сообщении и канале
@return ibroker_interface.ConsumeContextResponse Интерфейс контекста для RPC обработки
@note Создает обертку для обеспечения совместимости с интерфейсом
@warning Базовый контекст должен быть валидным для корректной работы
*/
func NewConsumeContextResponse(base *RabbitMQConsumeContext) ibroker_interface.ConsumeContextResponse {
	return &consumeContextResponse{RabbitMQConsumeContext: base}
}

/*
@brief Подтверждает успешную обработку fire-and-forget сообщения без отправки ответа
Выполняет подтверждение получения и обработки сообщения в брокере.
Функция отправляет ACK сигнал в RabbitMQ для удаления сообщения из очереди.
@note Метод должен быть вызван для каждого успешно обработанного сообщения
@warning Невызов Ack приведет к накоплению необработанных сообщений в очереди
*/
func (selfConsumeContext *consumeContext) Ack() {
	fmt.Printf("[INFO][Ack][%s] Event: %s, Correlation ID: %s\n",
		time.Now().Format("2006-01-02 15:04:05"),
		selfConsumeContext.EventSpec.Queue,
		selfConsumeContext.Delivery.CorrelationId())

	selfConsumeContext.Delivery.Ack(false)
}

/*
@brief Подтверждает успешную обработку RPC сообщения и отправляет ответ
Выполняет подтверждение получения сообщения и отправляет ответ отправителю.
Функция отправляет ACK сигнал в RabbitMQ и отправляет ответ в ReplyTo очередь.
@param response Кастомный ответ для отправки (может быть nil)
@note Отправляет ответ в ReplyTo очередь, если она настроена
@warning Невызов Ack приведет к накоплению необработанных сообщений в очереди
*/
func (selfConsumeContextResponse *consumeContextResponse) Ack(response any) {
	// Отправляем ответ только если указана reply_to очередь
	var replyTo string
	if selfConsumeContextResponse.EventSpec.ReplyToQueue != nil {
		replyTo = *selfConsumeContextResponse.EventSpec.ReplyToQueue
	}

	// Определяем тело ответа: если передан параметр - используем его, иначе стандартный ответ
	var responseBody any = "processed"
	customResponse := false
	if response != nil {
		responseBody = response
		customResponse = true
	}

	if replyTo != "" {
		if err := sendReply(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, replyTo, selfConsumeContextResponse.Delivery.CorrelationId(), "ok", responseBody); err != nil {
			fmt.Printf("[ERROR][Ack][%s] Failed to send reply: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		}
	}

	// Логируем успешную обработку
	if customResponse {
		fmt.Printf("[INFO][Ack][%s] MESSAGE PROCESSED SUCCESSFULLY (with custom response): Event: %s, Correlation ID: %s, ReplyTo: %s\n",
			time.Now().Format("2006-01-02 15:04:05"),
			selfConsumeContextResponse.EventSpec.Queue,
			selfConsumeContextResponse.Delivery.CorrelationId(),
			replyTo)
	} else {
		fmt.Printf("[INFO][Ack][%s] MESSAGE PROCESSED SUCCESSFULLY: Event: %s, Correlation ID: %s, ReplyTo: %s\n",
			time.Now().Format("2006-01-02 15:04:05"),
			selfConsumeContextResponse.EventSpec.Queue,
			selfConsumeContextResponse.Delivery.CorrelationId(),
			replyTo)
	}

	selfConsumeContextResponse.Delivery.Ack(false)
}

/*
@brief Отклоняет обработку RPC сообщения с возможностью повторной обработки
Выполняет отклонение сообщения и отправляет ответ об ошибке отправителю.
Функция реализует логику retry и dead letter queue для RPC сообщений.
@note Реализует логику retry и dead letter queue для RPC сообщений
@warning Сообщение может быть перемещено в dead letter queue после исчерпания retry
*/
func (selfConsumeContextResponse *consumeContextResponse) Nack() {
	retry_count := getRetryCount(selfConsumeContextResponse.Delivery.Headers())

	// Проверяем, что MaxRetries не nil
	if selfConsumeContextResponse.EventSpec.MaxRetries == nil {
		fmt.Printf("[WARN][Nack][%s] MaxRetries not configured for event %s, moving to dead letter\n",
			time.Now().Format("2006-01-02 15:04:05"),
			selfConsumeContextResponse.EventSpec.Queue)
		selfConsumeContextResponse.Reject()
		return
	}

	if retry_count < *selfConsumeContextResponse.EventSpec.MaxRetries {
		moveToRetry(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, selfConsumeContextResponse.EventSpec, selfConsumeContextResponse.Delivery, retry_count+1)
		selfConsumeContextResponse.Delivery.Ack(false)
	} else {
		// selfRMQConsumeCtx.Reject()
		var replyTo string
		if selfConsumeContextResponse.EventSpec.ReplyToQueue != nil {
			replyTo = *selfConsumeContextResponse.EventSpec.ReplyToQueue
		}

		// Отправляем структурированный ответ об ошибке
		errorResponse := map[string]any{
			"error":          "moved to dead letter",
			"message":        "max retries exceeded",
			"correlation_id": selfConsumeContextResponse.Delivery.CorrelationId(),
		}
		err := sendReply(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, replyTo, selfConsumeContextResponse.Delivery.CorrelationId(), "failed", errorResponse)
		if err != nil {
			fmt.Printf("[ERROR][Nack][%s] Failed to send error reply: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		} else {
			fmt.Printf("[INFO][Nack][%s] Error reply sent successfully\n", time.Now().Format("2006-01-02 15:04:05"))
		}
		err = MoveToDeadLetter(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, selfConsumeContextResponse.EventSpec, selfConsumeContextResponse.Delivery)
		if err != nil {
			fmt.Printf("[ERROR][Nack][%s] Failed to move to dead letter: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		} else {
			fmt.Printf("[INFO][Nack][%s] Message moved to dead letter successfully\n", time.Now().Format("2006-01-02 15:04:05"))
		}

		selfConsumeContextResponse.Delivery.Ack(false)
	}
}

/*
@brief Отклоняет обработку fire-and-forget сообщения с возможностью повторной обработки
Выполняет отклонение сообщения без отправки ответа отправителю.
Функция реализует логику retry и dead letter queue для fire-and-forget сообщений.
@note Реализует логику retry и dead letter queue для fire-and-forget сообщений
@warning Сообщение может быть перемещено в dead letter queue после исчерпания retry
*/
func (selfConsumeContext *consumeContext) Nack() {
	retry_count := getRetryCount(selfConsumeContext.Delivery.Headers())

	// Проверяем, что MaxRetries не nil
	if selfConsumeContext.EventSpec.MaxRetries == nil {
		fmt.Printf("[WARN][Nack][%s] MaxRetries not configured for event %s, moving to dead letter\n",
			time.Now().Format("2006-01-02 15:04:05"),
			selfConsumeContext.EventSpec.Queue)
		selfConsumeContext.Reject()
		return
	}

	if retry_count < *selfConsumeContext.EventSpec.MaxRetries {
		if err := moveToRetry(selfConsumeContext.ClientData, selfConsumeContext.Ch, selfConsumeContext.EventSpec, selfConsumeContext.Delivery, retry_count+1); err != nil {
			fmt.Printf("[ERROR][Nack][%s] Failed to move to retry: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		}
		selfConsumeContext.Delivery.Ack(false)
	} else {
		err := MoveToDeadLetter(selfConsumeContext.ClientData, selfConsumeContext.Ch, selfConsumeContext.EventSpec, selfConsumeContext.Delivery)
		if err != nil {
			fmt.Printf("[ERROR][Nack][%s] Failed to move to dead letter: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		} else {
			fmt.Printf("[INFO][Nack][%s] Message moved to dead letter successfully\n", time.Now().Format("2006-01-02 15:04:05"))
		}

		selfConsumeContext.Delivery.Ack(false)
	}
}

/*
@brief Окончательно отклоняет RPC сообщение с отправкой ответа об ошибке
Выполняет окончательное отклонение сообщения и отправляет структурированный ответ об ошибке.
Функция перемещает сообщение в dead letter queue и отправляет ответ отправителю.
@note Отправляет структурированный ответ об ошибке и перемещает в dead letter queue
@warning Сообщение будет окончательно отклонено без возможности повторной обработки
*/
func (selfConsumeContextResponse *consumeContextResponse) Reject() {
	// Отправляем структурированный ответ об ошибке
	errorResponse := map[string]any{
		"error":          "rejected",
		"message":        "message rejected and moved to dead letter",
		"correlation_id": selfConsumeContextResponse.Delivery.CorrelationId(),
	}
	if selfConsumeContextResponse.EventSpec.ReplyToQueue != nil {
		if err := sendReply(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, selfConsumeContextResponse.Delivery.ReplyTo(), selfConsumeContextResponse.Delivery.CorrelationId(), "failed", errorResponse); err != nil {
			fmt.Printf("[ERROR][Reject][%s] Failed to send error reply: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		}
	}
	if err := MoveToDeadLetter(selfConsumeContextResponse.ClientData, selfConsumeContextResponse.Ch, selfConsumeContextResponse.EventSpec, selfConsumeContextResponse.Delivery); err != nil {
		fmt.Printf("[ERROR][Reject][%s] Failed to move to dead letter: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
	} else {
		fmt.Printf("[INFO][Reject][%s] Message moved to dead letter successfully\n", time.Now().Format("2006-01-02 15:04:05"))
	}

	selfConsumeContextResponse.Delivery.Ack(false)
}

/*
@brief Окончательно отклоняет fire-and-forget сообщение без отправки ответа
Выполняет окончательное отклонение сообщения без отправки ответа отправителю.
Функция перемещает сообщение в dead letter queue для дальнейшего анализа.
@note Перемещает сообщение в dead letter queue
@warning Сообщение будет окончательно отклонено без возможности повторной обработки
*/
func (selfConsumeContext *consumeContext) Reject() {
	MoveToDeadLetter(selfConsumeContext.ClientData, selfConsumeContext.Ch, selfConsumeContext.EventSpec, selfConsumeContext.Delivery)

	selfConsumeContext.Delivery.Ack(false)
}

// ----- Помощники для повторных и мёртвых очередей -----

/*
@brief Получает количество попыток обработки сообщения из заголовков
Извлекает счетчик retry из заголовков AMQP сообщения для отслеживания количества попыток обработки.
Функция ищет заголовок "x-retry-count" и возвращает его значение или 0, если заголовок отсутствует.
@param headers Заголовки AMQP сообщения в формате amqp.Table
@return int Количество попыток обработки (0, если не указано)
@note Используется для реализации логики retry в обработчиках сообщений
@warning Отсутствие заголовка означает, что это первая попытка обработки
*/
func getRetryCount(headers amqp.Table) int {
	if headers == nil {
		return 0
	}
	if val, ok := headers["x-retry-count"]; ok {
		if i, ok := val.(int32); ok {
			return int(i)
		}
	}
	return 0
}

/*
@brief Отправляет сообщение в очередь retry с увеличенным счетчиком попыток
Перемещает сообщение в retry очередь для повторной обработки с увеличенным счетчиком попыток.
Функция добавляет заголовки x-retry-count и x-retry-timestamp для отслеживания попыток.
@param client Клиент RabbitMQ для доступа к конфигурации
@param ch Канал для публикации сообщения
@param event_spec Спецификация события с настройками retry
@param msg Сообщение для повторной обработки
@param retry_count Текущее количество попыток обработки
@return error Ошибка при перемещении сообщения в retry очередь
@note Добавляет заголовки x-retry-count и x-retry-timestamp
@warning Превышение MaxRetries приведет к перемещению в dead letter queue
*/
func moveToRetry(client *RabbitMQClient, ch domain.IAMQPChannel, event_spec models.EventType, msg domain.IAMQPDelivery, retry_count int) error {
	if event_spec.RetryToQueue == nil {
		return fmt.Errorf("retry queue not configured for event %s", event_spec.Queue)
	}

	q_spec, ok := client.Models.Queues[*event_spec.RetryToQueue]
	if !ok {
		return fmt.Errorf("retry queue %s not found in config", *event_spec.RetryToQueue)
	}

	headers := msg.Headers()
	if headers == nil {
		headers = amqp.Table{}
	}
	headers["x-retry-count"] = retry_count
	headers["x-retry-timestamp"] = time.Now().Unix()

	// Логируем retry попытку
	fmt.Printf("[INFO][moveToRetry][%s] MESSAGE RETRY ATTEMPT: Event: %s, Correlation ID: %s, Retry Count: %d/%d, Retry Queue: %s\n",
		time.Now().Format("2006-01-02 15:04:05"),
		event_spec.Queue,
		msg.CorrelationId(),
		retry_count,
		*event_spec.MaxRetries,
		*event_spec.RetryToQueue)

	return ch.Publish(
		q_spec.Exchange,
		q_spec.RoutingKey,
		false,
		false,
		amqp.Publishing{
			Headers:       headers,
			ContentType:   msg.ContentType(),
			CorrelationId: msg.CorrelationId(),
			ReplyTo:       msg.ReplyTo(),
			Body:          msg.Body(),
		},
	)
}

/*
@brief Отправляет сообщение в dead letter queue после исчерпания попыток
Перемещает сообщение в dead letter queue для дальнейшего анализа и мониторинга.
Функция добавляет заголовки с информацией об ошибке и времени перемещения.
@param client Клиент RabbitMQ для доступа к конфигурации
@param ch Канал для публикации сообщения
@param event_spec Спецификация события с настройками dead letter
@param msg Сообщение для перемещения в DLQ
@return error Ошибка при перемещении сообщения в dead letter queue
@note Добавляет метаданные для анализа: timestamp, reason, retry count
@warning Сообщения в dead letter queue требуют ручного анализа
*/
func MoveToDeadLetter(client *RabbitMQClient, ch domain.IAMQPChannel, event_spec models.EventType, msg domain.IAMQPDelivery) error {
	q_spec, ok := client.Models.Queues[event_spec.DeadToQueue]
	if !ok {
		return fmt.Errorf("dead-letter queue %s not found in config", event_spec.DeadToQueue)
	}

	headers := msg.Headers()
	if headers == nil {
		headers = amqp.Table{}
	}

	// Добавляем метаданные для анализа
	retry_count := getRetryCount(msg.Headers())
	headers["x-dlq-timestamp"] = time.Now().Unix()
	headers["x-dlq-reason"] = "max_retries_exceeded"
	headers["x-original-queue"] = event_spec.Queue
	headers["x-retry-count"] = retry_count
	if event_spec.MaxRetries != nil {
		headers["x-max-retries"] = *event_spec.MaxRetries
	} else {
		headers["x-max-retries"] = 0 // или не ставить вообще
	}
	headers["x-dlq-service"] = "broker_client"

	// Логируем попадание в DLQ
	if event_spec.MaxRetries != nil {
		fmt.Printf("[INFO][MoveToDeadLetter][%s] MESSAGE MOVED TO DEAD LETTER QUEUE: Event: %s, Correlation ID: %s, Retry Count: %d/%d, Dead Letter Queue: %s, Message Size: %d bytes\n",
			time.Now().Format("2006-01-02 15:04:05"),
			event_spec.Queue,
			msg.CorrelationId(),
			retry_count,
			*event_spec.MaxRetries,
			event_spec.DeadToQueue,
			len(msg.Body()))
	} else {
		fmt.Printf("[INFO][MoveToDeadLetter][%s] MESSAGE MOVED TO DEAD LETTER QUEUE: Event: %s, Correlation ID: %s, Dead Letter Queue: %s, Message Size: %d bytes\n",
			time.Now().Format("2006-01-02 15:04:05"),
			event_spec.Queue,
			msg.CorrelationId(),
			event_spec.DeadToQueue,
			len(msg.Body()))
	}

	return ch.Publish(
		q_spec.Exchange,
		q_spec.RoutingKey,
		false,
		false,
		amqp.Publishing{
			Headers:       headers,
			ContentType:   msg.ContentType(),
			CorrelationId: msg.CorrelationId(),
			ReplyTo:       msg.ReplyTo(),
			Body:          msg.Body(),
		},
	)
}

/*
@brief Отправляет ответное сообщение в указанную очередь для RPC запросов
Отправляет структурированный ответ в очередь, указанную в ReplyTo поле исходного сообщения.
Функция сериализует тело ответа в JSON и добавляет статус в заголовки сообщения.
@param client Клиент RabbitMQ для доступа к конфигурации
@param ch Канал для публикации ответа
@param reply_to Имя очереди для отправки ответа
@param corr_id Идентификатор корреляции для связывания запроса и ответа
@param status Статус ответа (success, error, rejected)
@param body Тело ответа для сериализации в JSON
@return error Ошибка при отправке ответного сообщения
@note Сериализует body в JSON и добавляет статус в заголовки
@warning Неверный correlation_id может привести к неправильной связке запроса и ответа
*/
func sendReply(client *RabbitMQClient, ch domain.IAMQPChannel, reply_to, corr_id, status string, body any) error {
	if reply_to == "" {
		return nil
	}

	q_spec, ok := client.Models.Queues[reply_to]
	if !ok {
		return fmt.Errorf("reply queue %s not found in config", reply_to)
	}

	// Сериализуем body напрямую (без обертки)
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("failed to marshal response body: %w", err)
	}

	// Добавляем статус в headers для информации
	headers := amqp.Table{
		"x-response-status": status,
	}

	fmt.Printf("[INFO][sendReply][%s] Sending reply: Reply To: %s, Correlation ID: %s, Status: %s, Body size: %d bytes\n",
		time.Now().Format("2006-01-02 15:04:05"),
		reply_to,
		corr_id,
		status,
		len(data))

	return ch.Publish(
		q_spec.Exchange,
		q_spec.RoutingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:   "application/json",
			CorrelationId: corr_id,
			Headers:       headers,
			Body:          data,
		},
	)
}
