package domain

import (
	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Структура для работы с AMQP соединением RabbitMQ
Инкапсулирует amqp.Connection и реализует интерфейс IAMQPConnection.
Предоставляет обертку над стандартным AMQP соединением для обеспечения тестируемости.
Структура управляет жизненным циклом соединения и созданием каналов.
@param conn Указатель на стандартное AMQP соединение
@return rabbitMQConnection Структура обертки AMQP соединения
@note Реализует интерфейс IAMQPConnection для обеспечения совместимости
@warning Соединение должно быть закрыто после использования
*/
type rabbitMQConnection struct {
	conn *amqp.Connection
}

// гарантия того, что при несовпадении сигнатур компилятор сразу выдаст ошибку
var _ IAMQPConnection = (*rabbitMQConnection)(nil)

/*
@brief Фабричная функция для создания AMQP соединения
Устанавливает соединение с RabbitMQ по указанному URL и возвращает обертку.
Функция выполняет подключение к брокеру и создает обертку для работы с соединением.
Поддерживает обработку ошибок подключения и валидацию URL.
@param url URL для подключения к RabbitMQ (например, "amqp://guest:guest@localhost:5672/")
@return IAMQPConnection Интерфейс AMQP соединения
@return error Ошибка при подключении к брокеру
@note Соединение должно быть закрыто после использования
@warning Неверный URL или недоступный брокер приведут к ошибке подключения
*/
func NewAMQPConnectionDial(url string) (IAMQPConnection, error) {
	connect, err := amqp.Dial(url)
	if err != nil {
		return nil, err
	}
	return &rabbitMQConnection{conn: connect}, nil
}

/*
@brief Закрывает соединение с RabbitMQ
Выполняет корректное закрытие соединения с брокером и освобождение ресурсов.
Закрытие соединения автоматически закрывает все связанные каналы.
@return error Ошибка при закрытии соединения
@note Метод должен быть вызван для освобождения ресурсов
@warning Незакрытое соединение может привести к утечкам ресурсов
*/
func (w *rabbitMQConnection) Close() error {
	return w.conn.Close()
}

/*
@brief Создает новый канал для работы с RabbitMQ
Создает новый AMQP канал для выполнения операций с брокером.
Каждый канал предоставляет независимый поток для операций публикации и потребления.
@return IAMQPChannel Интерфейс AMQP канала
@return error Ошибка при создании канала
@note Канал должен быть закрыт после использования
@warning Этот метод должен возвращать IAMQPChannel, а не *amqp.Channel
*/
func (w *rabbitMQConnection) Channel() (IAMQPChannel, error) {
	ch, err := w.conn.Channel()
	if err != nil {
		return nil, err
	}
	return &rabbitMQChannel{ch: ch}, nil
}
