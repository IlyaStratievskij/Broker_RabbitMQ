package mocks

import (
	"context"

	"broker_client/internal/rabbitmq/domain"

	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Мок-объект для тестирования AMQP соединений
Предоставляет контролируемую реализацию IAMQPConnection для unit-тестов.
*/
type MockAMQPConnection struct {
	Ch  domain.IAMQPChannel
	Err error
}

/*
@brief Закрывает мок-соединение
@return Ошибку из поля Err
*/
func (m *MockAMQPConnection) Close() error {
	return m.Err
}

/*
@brief Создает мок-канал
@return Мок-канал и ошибку (если Err не nil)
*/
func (m *MockAMQPConnection) Channel() (domain.IAMQPChannel, error) {
	if m.Err != nil {
		return nil, m.Err
	}
	return m.Ch, nil
}

/*
@brief Мок-объект для тестирования AMQP каналов
Предоставляет контролируемую реализацию IAMQPChannel для unit-тестов.
@note Содержит флаги для отслеживания вызовов методов и настраиваемые ошибки
*/
type MockAMQPChannel struct {
	CloseCalled bool
	CloseError  error

	Publishes  []amqp.Publishing
	PublishErr error

	ExchangeDeclareCalled bool
	ExchangeDeclareError  error

	QueueDeclareCalled bool
	QueueDeclareError  error

	QueueBindCalled bool
	QueueBindError  error

	ConsumeErr error
}

/*
@brief Закрывает мок-канал
@return Ошибку из поля CloseError
@note Устанавливает флаг CloseCalled в true
*/
func (m *MockAMQPChannel) Close() error {
	m.CloseCalled = true
	return m.CloseError
}

/*
@brief Публикует сообщение в мок-канале
@param exchange Имя обменника
@param key Ключ маршрутизации
@param mandatory Флаг обязательной доставки
@param immediate Флаг немедленной доставки
@param msg Сообщение для публикации
@return Ошибку из поля PublishErr
@note Сохраняет сообщение в поле Publishes для проверки в тестах
*/
func (m *MockAMQPChannel) Publish(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	if m.PublishErr != nil {
		return m.PublishErr
	}
	m.Publishes = append(m.Publishes, msg)
	return nil
}

/*
@brief Публикует сообщение с контекстом в мок-канале
@param ctx Контекст для передачи логгера
@param exchange Имя обменника
@param key Ключ маршрутизации
@param mandatory Флаг обязательной доставки
@param immediate Флаг немедленной доставки
@param msg Сообщение для публикации
@return Ошибку при публикации
@note Делегирует вызов методу Publish
*/
func (m *MockAMQPChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	return m.Publish(exchange, key, mandatory, immediate, msg)
}

/*
@brief Начинает потребление сообщений в мок-канале
@param queue Имя очереди
@param consumer Имя потребителя
@param autoAck Флаг автоматического подтверждения
@param exclusive Флаг эксклюзивности
@param noLocal Флаг запрета локальных сообщений
@param noWait Флаг не ожидания подтверждения
@param args Дополнительные аргументы
@return Канал для получения сообщений и ошибку
@note Создает буферизированный канал размером 10
*/
func (m *MockAMQPChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error) {
	if m.ConsumeErr != nil {
		return nil, m.ConsumeErr
	}
	ch := make(chan domain.IAMQPDelivery, 10)
	return ch, nil
}

/*
@brief Объявляет обменник в мок-канале
@param name Имя обменника
@param kind Тип обменника
@param durable Флаг долговечности
@param autoDelete Флаг автоудаления
@param internal Флаг внутреннего использования
@param noWait Флаг не ожидания подтверждения
@param args Дополнительные аргументы
@return Ошибку из поля ExchangeDeclareError
@note Устанавливает флаг ExchangeDeclareCalled в true
*/
func (m *MockAMQPChannel) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	m.ExchangeDeclareCalled = true
	return m.ExchangeDeclareError
}

/*
@brief Объявляет очередь в мок-канале
@param name Имя очереди
@param durable Флаг долговечности
@param autoDelete Флаг автоудаления
@param exclusive Флаг эксклюзивности
@param noWait Флаг не ожидания подтверждения
@param args Дополнительные аргументы
@return Пустую структуру очереди и ошибку из поля QueueDeclareError
@note Устанавливает флаг QueueDeclareCalled в true
*/
func (m *MockAMQPChannel) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	m.QueueDeclareCalled = true
	return amqp.Queue{}, m.QueueDeclareError
}

/*
@brief Привязывает очередь к обменнику в мок-канале
@param name Имя очереди
@param key Ключ маршрутизации
@param exchange Имя обменника
@param noWait Флаг не ожидания подтверждения
@param args Дополнительные аргументы
@return Ошибку из поля QueueBindError
@note Устанавливает флаг QueueBindCalled в true
*/
func (m *MockAMQPChannel) QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error {
	m.QueueBindCalled = true
	return m.QueueBindError
}

/*
@brief Устанавливает QoS в мок-канале
@param prefetchCount Количество предварительно загружаемых сообщений
@param prefetchSize Размер предварительно загружаемых данных
@param global Флаг глобального применения
@return Всегда возвращает nil (успех)
@note Мок-реализация не выполняет реальных операций
*/
func (m *MockAMQPChannel) Qos(prefetchCount, prefetchSize int, global bool) error {
	return nil
}

/*
@brief Мок-объект для тестирования доставленных сообщений
Предоставляет контролируемую реализацию IAMQPDelivery для unit-тестов.
@note Содержит флаги для отслеживания вызовов методов подтверждения
*/
type MockDelivery struct {
	AckCalled  bool
	NackCalled bool
	RejCalled  bool

	CorrId  string
	Hdrs    amqp.Table
	RplTo   string
	CntntTp string
	Bd      []byte
}

/*
@brief Подтверждает обработку сообщения в мок-доставке
@param multiple Флаг подтверждения нескольких сообщений
@return Всегда возвращает nil (успех)
@note Устанавливает флаг AckCalled в true
*/
func (m *MockDelivery) Ack(multiple bool) error {
	m.AckCalled = true
	return nil
}

/*
@brief Отклоняет обработку сообщения в мок-доставке
@param multiple Флаг отклонения нескольких сообщений
@param requeue Флаг возврата в очередь
@return Всегда возвращает nil (успех)
@note Устанавливает флаг NackCalled в true
*/
func (m *MockDelivery) Nack(multiple, requeue bool) error {
	m.NackCalled = true
	return nil
}

/*
@brief Отклоняет сообщение в мок-доставке
@param requeue Флаг возврата в очередь
@return Всегда возвращает nil (успех)
@note Устанавливает флаг RejCalled в true
*/
func (m *MockDelivery) Reject(requeue bool) error {
	m.RejCalled = true
	return nil
}

/*
@brief Возвращает идентификатор корреляции из мок-доставки
@return Значение поля CorrId
*/
func (m *MockDelivery) CorrelationId() string { return m.CorrId }

/*
@brief Возвращает заголовки из мок-доставки
@return Значение поля Hdrs
*/
func (m *MockDelivery) Headers() amqp.Table { return m.Hdrs }

/*
@brief Возвращает очередь ответа из мок-доставки
@return Значение поля RplTo
*/
func (m *MockDelivery) ReplyTo() string { return m.RplTo }

/*
@brief Возвращает тип контента из мок-доставки
@return Значение поля CntntTp
*/
func (m *MockDelivery) ContentType() string { return m.CntntTp }

/*
@brief Возвращает тело сообщения из мок-доставки
@return Значение поля Bd
*/
func (m *MockDelivery) Body() []byte { return m.Bd }
