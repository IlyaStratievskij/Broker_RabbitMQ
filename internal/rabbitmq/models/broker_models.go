package models

/*
@brief Основная структура конфигурации брокера
Содержит все настройки для работы с RabbitMQ: обменники, очереди, типы событий и сервисы.
Конфигурация загружается из JSON файла при инициализации клиента и определяет всю инфраструктуру брокера.
Включает в себя определения обменников, очередей, типов событий и прав доступа сервисов.
@param Title Название конфигурации для идентификации версии
@param Version Версия конфигурации для совместимости
@param Format Формат конфигурации (JSON)
@param Exchanges Карта обменников с их типами и описаниями
@param Queues Карта очередей с настройками TTL, DLQ и retry
@param EventTypes Карта типов событий с настройками обработки
@param Services Карта сервисов с правами на публикацию и подписку
@return Config Структура конфигурации брокера
@note Загружается из JSON файла при инициализации клиента
@warning Изменение структуры требует обновления всех клиентов
*/
type Config struct {
	Title      string                  `json:"title"`
	Version    string                  `json:"version"`
	Format     string                  `json:"format"`
	Exchanges  map[string]ExchangeSpec `json:"exchanges"`
	Queues     map[string]QueueSpec    `json:"queues"`
	EventTypes map[string]EventType    `json:"event_types"`
	Services   map[string]ServiceSpec  `json:"services"`
}

/*
@brief Конфигурация обменника (exchange) в RabbitMQ
Определяет тип обменника и его описание для маршрутизации сообщений.
Обменники используются для маршрутизации сообщений от производителей к очередям на основе правил.
Каждый обменник имеет определенный тип, который определяет алгоритм маршрутизации сообщений.
@param Type Тип обменника (direct, topic, fanout, headers)
@param Description Описание назначения обменника
@return ExchangeSpec Структура конфигурации обменника
@note Поддерживаемые типы: direct, topic, fanout, headers
@warning Неправильный тип обменника может привести к неправильной маршрутизации сообщений
*/
type ExchangeSpec struct {
	Type        string `json:"type"`
	Description string `json:"description"`
}

/*
@brief Конфигурация очереди в RabbitMQ
Определяет параметры очереди, включая привязку к обменнику, настройки TTL и dead letter.
Очереди являются конечными точками для сообщений и определяют правила их обработки.
Включает настройки для retry логики, dead letter queues и ограничений размера.
@param Exchange Имя обменника, к которому привязана очередь
@param RoutingKey Ключ маршрутизации для привязки к обменнику
@param Durable Если true, очередь переживет перезапуск сервера
@param Exclusive Если true, очередь доступна только текущему соединению
@param AutoDelete Если true, очередь удаляется при отсутствии потребителей
@param XMessageTTLMs Время жизни сообщений в очереди в миллисекундах
@param XMaxLengthBytes Максимальный размер очереди в байтах
@param XDeadLetterExchange Обменник для сообщений, которые не могут быть доставлены
@param XDeadLetterRoutingKey Ключ маршрутизации для dead letter exchange
@return QueueSpec Структура конфигурации очереди
@note Поля именованы так, чтобы соответствовать JSON (включая дефисы и суффиксы)
@warning Неправильная конфигурация TTL может привести к потере сообщений
*/
type QueueSpec struct {
	Exchange              string `json:"exchange"`
	RoutingKey            string `json:"routing_key"`
	Durable               *bool  `json:"durable,omitempty"`
	Exclusive             *bool  `json:"exclusive,omitempty"`
	AutoDelete            *bool  `json:"auto_delete,omitempty"`
	XMessageTTLMs         *int64 `json:"x-message-ttl_ms,omitempty"`
	XMaxLengthBytes       *int64 `json:"x-max-length-bytes,omitempty"`
	XDeadLetterExchange   string `json:"x-dead-letter-exchange"`
	XDeadLetterRoutingKey string `json:"x-dead-letter-routing-key"`
}

/*
@brief Конфигурация типа события в брокере
Определяет настройки обработки конкретного типа события, включая очереди, retry логику и примеры.
События определяют бизнес-операции в системе и их параметры обработки.
Включает настройки для RPC паттернов, retry механизмов и примеры структур данных.
@param Queue Основная очередь для обработки события
@param ReplyToQueue Очередь для ответов RPC запросов (опционально)
@param DeadToQueue Dead letter очередь для неуспешно обработанных сообщений
@param RetryToQueue Очередь для повторной обработки (опционально)
@param Mandatory Если true, сообщение должно быть доставлено в очередь
@param DeliveryMode Режим доставки (1 - непостоянный, 2 - постоянный)
@param PublisherConfirms Если true, включены подтверждения публикации
@param RequestExample Пример структуры запроса для документации
@param ResponseExample Пример структуры ответа для RPC событий
@param MaxRetries Максимальное количество попыток обработки
@param ConsumerPrefetch Количество сообщений для предварительной загрузки
@return EventType Структура конфигурации типа события
@note Содержит настройки для RPC (ReplyToQueue) и retry механизмов
@warning Превышение MaxRetries приведет к перемещению в dead letter queue
*/
type EventType struct {
	Queue             string                 `json:"queue"`
	ReplyToQueue      *string                `json:"reply_to_queue,omitempty"`
	DeadToQueue       string                 `json:"dead_to_queue"`
	RetryToQueue      *string                `json:"retry_to_queue,omitempty"`
	Mandatory         *bool                  `json:"mandatory,omitempty"`
	DeliveryMode      *int                   `json:"delivery_mode,omitempty"`
	PublisherConfirms *bool                  `json:"publisher_confirms,omitempty"`
	RequestExample    map[string]interface{} `json:"request_example"`
	ResponseExample   map[string]interface{} `json:"response_example"`
	MaxRetries        *int                   `json:"max_retries,omitempty"`
	ConsumerPrefetch  *int                   `json:"consumer_prefetch,omitempty"`
}

/*
@brief Конфигурация сервиса в брокере
Определяет, какие типы событий сервис может публиковать и на какие подписываться.
Сервисы определяют права доступа к событиям и обеспечивают безопасность системы.
Каждый сервис имеет четко определенный набор операций, которые он может выполнять.
@param Publishes Список типов событий, которые сервис может публиковать
@param Subscribes Список типов событий, на которые сервис может подписываться
@return ServiceSpec Структура конфигурации сервиса
@note Используется для валидации прав доступа сервиса к событиям
@warning Попытка публикации/подписки на неразрешенные события будет отклонена
*/
type ServiceSpec struct {
	Publishes  []string `json:"publishes"`
	Subscribes []string `json:"subscribes"`
}
