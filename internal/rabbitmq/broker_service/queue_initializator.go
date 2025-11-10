package broker_service

import (
	"fmt"
	"time"

	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/models"

	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Создает все очереди, необходимые для работы сервиса
Инициализирует все очереди, определенные в конфигурации, для обработки сообщений.
Функция создает временный канал для инициализации и закрывает его после завершения.
Поддерживает настройки TTL, dead letter queues, retry логики и привязки к обменникам.
@param queues Карта очередей для инициализации с их параметрами и настройками
@return error Ошибка при инициализации любой из очередей
@note Создает временный канал для инициализации и закрывает его после завершения
@warning Ошибка инициализации любой очереди прерывает весь процесс
*/
func (selfRMQClient *RabbitMQClient) InitializeServiceQueues(queues map[string]models.QueueSpec) error {
	if selfRMQClient == nil || selfRMQClient.Conn == nil {
		return fmt.Errorf("connection is not initialized")
	}

	// Создаем канал для инициализации
	ch, err := selfRMQClient.Conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to create channel: %w", err)
	}
	defer ch.Close()

	// Инициализируем каждую очередь из списка сервиса
	for name := range queues {
		if err := initializeQueue(selfRMQClient, ch, name); err != nil {
			return fmt.Errorf("failed to initialize queue '%s': %w", name, err)
		}
		fmt.Printf("[INFO][InitializeServiceQueues][%s] Queue '%s' initialized successfully\n", time.Now().Format("2006-01-02 15:04:05"), name)
	}

	fmt.Printf("[INFO][InitializeServiceQueues][%s] All queues initialized successfully\n", time.Now().Format("2006-01-02 15:04:05"))
	return nil
}

/*
@brief Создает очередь с параметрами из конфигурации и привязывает к обменнику
Создает отдельную очередь с указанными параметрами из конфигурации и привязывает к обменнику.
Функция извлекает параметры очереди из конфигурации и создает очередь с настройками TTL, dead letter и retry.
Поддерживает различные параметры очереди: durable, exclusive, autoDelete, размер и время жизни.
@param client Клиент RabbitMQ для доступа к конфигурации
@param ch Канал для создания очереди
@param queueName Имя очереди для создания
@return error Ошибка при создании очереди или привязке к обменнику
@note Создает очередь с настройками TTL, dead letter и привязывает к обменнику
@warning Неверное имя очереди или отсутствие в конфигурации приведет к ошибке
*/
func initializeQueue(client *RabbitMQClient, ch domain.IAMQPChannel, queueName string) error {
	if client == nil {
		return fmt.Errorf("client is nil")
	}
	if ch == nil {
		return fmt.Errorf("channel is nil")
	}

	// Получаем конфигурацию очереди
	queueSpec, exists := client.Models.Queues[queueName]
	if !exists {
		return fmt.Errorf("queue '%s' not found in configuration", queueName)
	}

	// Подготавливаем аргументы для очереди
	args := make(amqp.Table)

	if queueSpec.XMessageTTLMs != nil {
		args["x-message-ttl"] = *queueSpec.XMessageTTLMs
	}
	if queueSpec.XMaxLengthBytes != nil {
		args["x-max-length-bytes"] = *queueSpec.XMaxLengthBytes
	}
	if queueSpec.XDeadLetterExchange != "" {
		args["x-dead-letter-exchange"] = queueSpec.XDeadLetterExchange
	}
	if queueSpec.XDeadLetterRoutingKey != "" {
		args["x-dead-letter-routing-key"] = queueSpec.XDeadLetterRoutingKey
	}

	// Определяем параметры очереди
	durable := true
	exclusive := false
	autoDelete := false

	if queueSpec.Durable != nil {
		durable = *queueSpec.Durable
	}
	if queueSpec.Exclusive != nil {
		exclusive = *queueSpec.Exclusive
	}
	if queueSpec.AutoDelete != nil {
		autoDelete = *queueSpec.AutoDelete
	}

	// Создаем очередь с параметрами из конфигурации
	_, err := ch.QueueDeclare(
		queueName,  // name
		durable,    // durable
		autoDelete, // auto-deleted
		exclusive,  // exclusive, доступность очереди только для текущего соединения, если соединение закрывается, то при true удаляется
		false,      // no-wait
		args,       // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	// Выполняем binding очереди к exchange
	err = ch.QueueBind(
		queueName,            // queue name
		queueSpec.RoutingKey, // routing key
		queueSpec.Exchange,   // exchange
		false,                // no-wait
		nil,                  // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to bind queue to exchange: %w", err)
	}

	fmt.Printf("Queue: %s -> %s (routing: %s)\n",
		queueName,
		queueSpec.Exchange,
		queueSpec.RoutingKey)

	return nil
}
