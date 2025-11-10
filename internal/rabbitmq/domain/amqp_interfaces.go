package domain

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Интерфейс для работы с AMQP соединением
Предоставляет методы для управления соединением с AMQP брокером (RabbitMQ).
Интерфейс инкапсулирует операции создания каналов и управления жизненным циклом соединения.
Обеспечивает абстракцию над конкретной реализацией AMQP клиента для тестируемости.
@param Close Закрывает соединение с AMQP брокером
@param Channel Создает новый канал для работы с брокером
@return IAMQPChannel Интерфейс канала для работы с брокером
@return error Ошибка при создании канала
@note Соединение должно быть закрыто после использования
@warning Незакрытое соединение может привести к утечкам ресурсов
*/
type IAMQPConnection interface {
	// Основные необходимые методы
	Close() error
	Channel() (IAMQPChannel, error)
}

/*
@brief Интерфейс для работы с AMQP каналом
Предоставляет методы для публикации, потребления сообщений и управления очередями и обменниками.
Интерфейс инкапсулирует все операции работы с каналом AMQP для отправки и получения сообщений.
Обеспечивает абстракцию над конкретной реализацией AMQP канала для тестируемости.
@param Close Закрывает канал и освобождает ресурсы
@param Publish Отправляет сообщение в указанный обменник
@param PublishWithContext Отправляет сообщение с поддержкой отмены через контекст
@param Consume Начинает потребление сообщений из указанной очереди
@param ExchangeDeclare Создает обменник с указанными параметрами
@param QueueDeclare Создает очередь с указанными параметрами
@param QueueBind Создает привязку между очередью и обменником
@param Qos Настраивает количество сообщений для предварительной загрузки
@return error Ошибка при выполнении операции
@note Канал должен быть закрыт после использования
@warning Незакрытый канал может привести к утечкам ресурсов
*/
type IAMQPChannel interface {
	// Основные методы канала
	Close() error

	// Методы публикации
	Publish(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error

	// Методы потребления
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (AMQPDeliveryChannel, error)

	// Методы декларации
	ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error

	// Методы управления качеством обслуживания
	Qos(prefetchCount, prefetchSize int, global bool) error
}

/*
@brief Интерфейс для работы с доставленным сообщением
Предоставляет методы для подтверждения, отклонения сообщений и доступа к их данным.
Интерфейс инкапсулирует операции работы с доставленным сообщением для управления его жизненным циклом.
Обеспечивает доступ к метаданным сообщения и методам подтверждения обработки.
@param Ack Подтверждает успешную обработку сообщения
@param Nack Отклоняет сообщение с возможностью повторной постановки в очередь
@param Reject Отклоняет сообщение с возможностью повторной постановки в очередь
@param CorrelationId Возвращает ID для сопоставления запроса и ответа
@param Headers Возвращает таблицу заголовков сообщения
@param ReplyTo Возвращает имя очереди для отправки ответа (для RPC)
@param ContentType Возвращает MIME-тип содержимого сообщения
@param Body Возвращает содержимое сообщения в виде байтов
@return string Строковое значение метаданных
@return amqp.Table Таблица заголовков сообщения
@return []byte Содержимое сообщения
@return error Ошибка при подтверждении/отклонении
@note Сообщение должно быть подтверждено (Ack), отклонено (Nack) или отклонено с повторной постановкой в очередь (Reject)
@warning Неподтвержденные сообщения могут быть повторно доставлены
*/
type IAMQPDelivery interface {
	// Методы подтверждения сообщения
	Ack(multiple bool) error
	Nack(multiple, requeue bool) error
	Reject(requeue bool) error

	// Методы доступа к данным сообщения
	CorrelationId() string
	Headers() amqp.Table
	ReplyTo() string
	ContentType() string
	Body() []byte
}

/*
@brief Тип канала для получения доставленных сообщений
Предоставляет поток доставленных сообщений для обработки потребителем.
Канал обеспечивает потоковую доставку сообщений от брокера к потребителю.
Сообщения доставляются в порядке их поступления в очередь.
@param AMQPDeliveryChannel Канал только для чтения с доставленными сообщениями
@return IAMQPDelivery Интерфейс доставленного сообщения
@note Канал закрывается автоматически при закрытии соединения или канала
@warning Блокирующие операции в обработчике могут замедлить получение новых сообщений
*/
type AMQPDeliveryChannel <-chan IAMQPDelivery
