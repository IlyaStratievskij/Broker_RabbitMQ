package broker_service

import (
	"fmt"
	"time"

	"broker_client/internal/rabbitmq/domain"
	"broker_client/internal/rabbitmq/models"
)

/*
@brief Создает все обменники, необходимые для работы сервиса
Инициализирует все обменники, определенные в конфигурации, для обеспечения маршрутизации сообщений.
Функция создает временный канал для инициализации и закрывает его после завершения.
Поддерживает обработку ошибок и логирование процесса инициализации.
@param exchanges Карта обменников для инициализации с их типами и описаниями
@return error Ошибка при инициализации любого из обменников
@note Создает временный канал для инициализации и закрывает его после завершения
@warning Ошибка инициализации любого обменника прерывает весь процесс
*/
func (selfRMQClient *RabbitMQClient) InitializeServiceExchanges(exchanges map[string]models.ExchangeSpec) error {
	if selfRMQClient == nil || selfRMQClient.Conn == nil {
		return fmt.Errorf("connection is not initialized")
	}
	// Создаем канал для инициализации
	ch, err := selfRMQClient.Conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to create channel: %w", err)
	}
	defer ch.Close()

	// Инициализируем каждый exchange из списка сервиса
	for name := range exchanges {
		if err := initializeExchange(selfRMQClient, ch, name); err != nil {
			return fmt.Errorf("failed to initialize exchange '%s': %w", name, err)
		}
		fmt.Printf("[INFO][InitializeServiceExchanges][%s] Exchange '%s' initialized successfully\n", time.Now().Format("2006-01-02 15:04:05"), name)
	}

	fmt.Printf("[INFO][InitializeServiceExchanges][%s] All exchanges initialized successfully\n", time.Now().Format("2006-01-02 15:04:05"))
	return nil
}

/*
@brief Создает обменник с параметрами из конфигурации
Создает отдельный обменник с указанными параметрами из конфигурации.
Функция извлекает параметры обменника из конфигурации и создает durable обменник.
Поддерживает различные типы обменников: direct, topic, fanout, headers.
@param client Клиент RabbitMQ для доступа к конфигурации
@param ch Канал для создания обменника
@param exchangeName Имя обменника для создания
@return error Ошибка при создании обменника
@note Создает durable обменник с параметрами из конфигурации
@warning Неверное имя обменника или отсутствие в конфигурации приведет к ошибке
*/
func initializeExchange(client *RabbitMQClient, ch domain.IAMQPChannel, exchangeName string) error {
	if client == nil {
		return fmt.Errorf("client is nil")
	}
	if ch == nil {
		return fmt.Errorf("channel is nil")
	}
	// Получаем конфигурацию exchange
	exchangeSpec, exists := client.Models.Exchanges[exchangeName]
	if !exists {
		return fmt.Errorf("exchange '%s' not found in configuration", exchangeName)
	}

	// Создаем exchange с параметрами из конфигурации
	err := ch.ExchangeDeclare(
		exchangeName,      // name
		exchangeSpec.Type, // type (direct, topic, fanout, headers)
		true,              // durable
		false,             // auto-deleted
		false,             // internal
		false,             // no-wait
		nil,               // arguments
	)
	if err != nil {
		return fmt.Errorf("failed to declare exchange: %w", err)
	}

	fmt.Printf("Exchange: %s (type: %s) - %s\n",
		exchangeName,
		exchangeSpec.Type,
		exchangeSpec.Description)

	return nil
}
