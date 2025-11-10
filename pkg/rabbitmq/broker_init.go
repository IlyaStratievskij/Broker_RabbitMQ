package broker_rmq

import (
	"context"
	"fmt"
	"time"

	"broker_client/internal/rabbitmq/broker_service"
	"broker_client/internal/rabbitmq/config"
	"broker_client/internal/rabbitmq/domain"
	"broker_client/pkg/ibroker_interface"
)

var (
	loadConfigFunc            = config.LoadConfig
	newAMQPConnectionDial     = domain.NewAMQPConnectionDial
	newRabbitMQClientInternal = broker_service.NewRabbitMQClientInternal
)

/*
@brief Основная фабричная функция для создания клиента RabbitMQ
Загружает конфигурацию, устанавливает соединение и инициализирует все необходимые компоненты.
Функция выполняет полную инициализацию клиента: загрузку конфигурации, создание соединения,
инициализацию обменников и очередей, настройку прав доступа сервиса.
@param service Имя сервиса из конфигурации для определения прав доступа
@param url URL для подключения к RabbitMQ брокеру
@return ibroker_interface.IBrokerClient Интерфейс клиента брокера
@return error Ошибка при инициализации клиента
@note Выполняет полную инициализацию: загрузку конфигурации, создание соединения, инициализацию обменников и очередей
@warning Неверное имя сервиса или недоступный брокер приведут к ошибке инициализации
*/
func NewRabbitMQClient(service string, url string) (ibroker_interface.IBrokerClient, error) {
	fmt.Printf("[INFO][NewRabbitMQClient][%s] Creating new RabbitMQ client. URL=%s\n", time.Now().Format("2006-01-02 15:04:05"), url)

	// Загружаем конфигурацию для проверки существования сервиса
	model, err := loadConfigFunc("./broker_client/rabbitmq_queue_config.json")
	if err != nil {
		fmt.Printf("[ERROR][NewRabbitMQClient][%s] Load broker config failed: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		return nil, fmt.Errorf("load broker config failed: %w", err)
	}

	// Проверяем, существует ли сервис в конфигурации
	if _, exists := model.Services[service]; !exists {
		fmt.Printf("[ERROR][NewRabbitMQClient][%s] Service '%s' not found in configuration\n", time.Now().Format("2006-01-02 15:04:05"), service)
		return nil, fmt.Errorf("service '%s' not found in configuration", service)
	}

	fmt.Printf("[INFO][NewRabbitMQClient][%s] Service '%s' found in configuration, proceeding with connection\n", time.Now().Format("2006-01-02 15:04:05"), service)

	conn, err := newAMQPConnectionDial(url)
	if err != nil {
		fmt.Printf("[ERROR][NewRabbitMQClient][%s] RabbitMQ dial failed: %v\n", time.Now().Format("2006-01-02 15:04:05"), err)
		return nil, fmt.Errorf("rabbitmq dial failed: %w", err)
	}

	client := newRabbitMQClientInternal(conn, model)

	// Заполняем карту событий для сервиса
	if err := client.PopulateServiceEvents(service); err != nil {
		client.Close(context.Background(), 10*time.Second)
		return nil, fmt.Errorf("failed to read events: %w", err)
	}

	// Инициализируем exchanges для сервиса
	if err := client.InitializeServiceExchanges(model.Exchanges); err != nil {
		client.Close(context.Background(), 10*time.Second)
		return nil, fmt.Errorf("exchanges error: %w", err)
	}

	// Инициализируем очереди для сервиса
	if err := client.InitializeServiceQueues(model.Queues); err != nil {
		client.Close(context.Background(), 10*time.Second)
		return nil, fmt.Errorf("queues error: %w", err)
	}

	return client, nil
}
