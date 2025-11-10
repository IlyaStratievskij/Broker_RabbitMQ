package broker_service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"broker_client/internal/rabbitmq/models"

	"broker_client/internal/rabbitmq/domain"
)

/*
@brief Базовый интерфейс для AMQP соединений
Определяет минимальный набор методов для работы с AMQP соединением.
Интерфейс используется для обеспечения совместимости с различными реализациями соединений.
Предоставляет только необходимые методы для управления жизненным циклом соединения.
@param Close Закрывает соединение и освобождает ресурсы
@return error Ошибка при закрытии соединения
@note Интерфейс используется для абстракции над конкретными реализациями
@warning Незакрытое соединение может привести к утечкам ресурсов
*/
type AMQPConnection interface {
	Close() error
}

/*
@brief Структура клиента RabbitMQ с поддержкой graceful shutdown
Содержит соединение с брокером, конфигурацию и управляет жизненным циклом операций.
Клиент обеспечивает полный жизненный цикл работы с брокером: подключение, инициализацию, работу и корректное завершение.
Поддерживает graceful shutdown для корректного завершения работы с ожиданием завершения активных операций.
@param Conn Соединение с AMQP брокером
@param Models Конфигурация брокера с настройками очередей и событий
@param EventsPublish Карта событий, которые сервис может публиковать
@param EventsSubscribe Карта событий, на которые сервис может подписываться
@param wg WaitGroup для отслеживания активных горутин и задач
@param shutdownOnce Once для гарантии однократного выполнения shutdown
@param shutdownCtx Контекст для уведомления о начале завершения
@param shutdownCancel Функция отмены контекста завершения
@param shuttingDown Атомарный флаг состояния завершения работы
@param CloseFunc Функция для закрытия соединения
@return RabbitMQClient Структура клиента RabbitMQ
@note Поддерживает graceful shutdown для корректного завершения работы
@warning Клиент должен быть корректно закрыт для освобождения ресурсов
*/
type RabbitMQClient struct {
	// Conn            *amqp.Connection
	Conn            domain.IAMQPConnection
	Models          *models.Config
	EventsPublish   map[string]models.EventType
	EventsSubscribe map[string]models.EventType

	// поля для graceful shutdown
	wg             sync.WaitGroup     // отслеживает активные горутины и задачи
	shutdownOnce   sync.Once          // гарантирует, что shutdown выполняется только один раз
	shutdownCtx    context.Context    // контекст для уведомления о начале завершения
	shutdownCancel context.CancelFunc // функция отмены контекста завершения
	shuttingDown   atomic.Bool        // атомарный флаг состояния завершения работы

	CloseFunc func() error
}

/*
@brief Возвращает контекст для отслеживания состояния завершения работы клиента
@return Контекст завершения работы
*/
func (selfRMQClient *RabbitMQClient) ShutdownContext() context.Context {
	return selfRMQClient.shutdownCtx
}

/*
@brief Атомарно устанавливает флаг состояния завершения работы
@param b Значение флага завершения работы
*/
func (selfRMQClient *RabbitMQClient) SetShuttingDown(b bool) {
	selfRMQClient.shuttingDown.Store(b)
}

/*
@brief Загружает события, которые сервис может публиковать и на которые может подписываться
@param serviceName Имя сервиса из конфигурации
@return Ошибку при загрузке событий
@note Заполняет поля EventsPublish и EventsSubscribe на основе конфигурации сервиса
*/
func (selfRMQClient *RabbitMQClient) PopulateServiceEvents(serviceName string) error {
	// Проверяем, существует ли сервис в конфигурации
	serviceSpec, exists := selfRMQClient.Models.Services[serviceName]
	if !exists {
		fmt.Printf("[ERROR][PopulateServiceEvents][%s] Service '%s' not found in configuration\n", time.Now().Format("2006-01-02 15:04:05"), serviceName)
		return fmt.Errorf("service '%s' not found in configuration", serviceName)
	}

	fmt.Printf("[INFO][PopulateServiceEvents][%s] Populating events for service: %s\n", time.Now().Format("2006-01-02 15:04:05"), serviceName)

	// Добавляем события, которые сервис публикует
	for _, eventType := range serviceSpec.Publishes {
		if event, exists := selfRMQClient.Models.EventTypes[eventType]; exists {
			selfRMQClient.EventsPublish[eventType] = event
			fmt.Printf("[INFO][PopulateServiceEvents][%s] Added publish event: %s\n", time.Now().Format("2006-01-02 15:04:05"), eventType)
		}
	}

	// Добавляем события, на которые сервис подписывается
	for _, eventType := range serviceSpec.Subscribes {
		if event, exists := selfRMQClient.Models.EventTypes[eventType]; exists {
			selfRMQClient.EventsSubscribe[eventType] = event
			fmt.Printf("[INFO][PopulateServiceEvents][%s] Added subscribe event: %s\n", time.Now().Format("2006-01-02 15:04:05"), eventType)
		}
	}

	fmt.Printf("[INFO][PopulateServiceEvents][%s] Total events loaded for service '%s': Publishes=%d Subscribes=%d\n", time.Now().Format("2006-01-02 15:04:05"), serviceName, len(selfRMQClient.EventsPublish), len(selfRMQClient.EventsSubscribe))
	return nil
}

/*
@brief Выполняет graceful shutdown клиента с контекстом и таймаутом
@param ctx Контекст для передачи логгера
@param timeout Максимальное время ожидания завершения
@return Ошибку при закрытии
@note Объединяет функциональность простого закрытия и graceful shutdown
*/
func (selfRMQClient *RabbitMQClient) Close(ctx context.Context, timeout time.Duration) error {
	if selfRMQClient == nil {
		return nil
	}
	if selfRMQClient.Conn == nil {
		return nil
	}

	// Иначе выполняем graceful shutdown
	ctx_timeout, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return selfRMQClient.Shutdown(ctx_timeout)
}

/*
@brief Фабричная функция для создания клиента RabbitMQ
@param conn Соединение с RabbitMQ
@param model Конфигурация брокера
@return Указатель на созданный клиент
@note Инициализирует контекст завершения работы и WaitGroup для graceful shutdown
*/
func NewRabbitMQClientInternal(conn domain.IAMQPConnection, model *models.Config) *RabbitMQClient {
	c := &RabbitMQClient{
		Conn:            conn,
		Models:          model,
		EventsPublish:   make(map[string]models.EventType),
		EventsSubscribe: make(map[string]models.EventType),
		// AnsweringChannelsMap:   make(map[string]chan any),
		// AnsweringChannelsMutex: sync.RWMutex{},
	}
	// Создаём контекст отмены для уведомления активных горутин, он будет отменён в конце shutdown
	// позволит горутинам узнать о завершении процесса и корректно завершить работу
	c.shutdownCtx, c.shutdownCancel = context.WithCancel(context.Background())
	c.wg = sync.WaitGroup{}
	return c
}
