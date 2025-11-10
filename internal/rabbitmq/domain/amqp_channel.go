package domain

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
)

/*
@brief Структура для работы с AMQP каналом RabbitMQ
Инкапсулирует amqp.Channel и реализует интерфейс IAMQPChannel.
Предоставляет обертку над стандартным AMQP каналом для обеспечения тестируемости.
Структура управляет операциями публикации, потребления и декларации ресурсов.
@param ch Указатель на стандартный AMQP канал
@return rabbitMQChannel Структура обертки AMQP канала
@note Реализует интерфейс IAMQPChannel для обеспечения совместимости
@warning Канал должен быть закрыт после использования
*/
type rabbitMQChannel struct {
	ch *amqp.Channel
}

// гарантия того, что при несовпадении сигнатур компилятор сразу выдаст ошибку
var _ IAMQPChannel = (*rabbitMQChannel)(nil)

/*
@brief Закрывает канал RabbitMQ
Выполняет корректное закрытие канала и освобождение ресурсов.
Закрытие канала прерывает все активные операции публикации и потребления.
@return error Ошибка при закрытии канала
@note Метод должен быть вызван для освобождения ресурсов
@warning Незакрытый канал может привести к утечкам ресурсов
*/
func (r *rabbitMQChannel) Close() error {
	return r.ch.Close()
}

/*
@brief Отправляет сообщение в указанный обменник
@param exchange Имя обменника
@param key Ключ маршрутизации
@param mandatory Если true, сообщение должно быть доставлено в очередь
@param immediate Если true, сообщение должно быть немедленно доставлено потребителю
@param msg Структура с данными сообщения
@return Ошибку при публикации
*/
func (r *rabbitMQChannel) Publish(exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	return r.ch.Publish(exchange, key, mandatory, immediate, msg)
}

/*
@brief Отправляет сообщение в указанный обменник с поддержкой отмены через контекст
@param ctx Контекст для передачи логгера
@param exchange Имя обменника
@param key Ключ маршрутизации
@param mandatory Если true, сообщение должно быть доставлено в очередь
@param immediate Если true, сообщение должно быть немедленно доставлено потребителю
@param msg Структура с данными сообщения
@return Ошибку при публикации
*/
func (r *rabbitMQChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
	return r.ch.PublishWithContext(ctx, exchange, key, mandatory, immediate, msg)
}

/*
@brief Начинает потребление сообщений из указанной очереди
@param queue Имя очереди для потребления
@param consumer Имя потребителя (пустая строка для автогенерации)
@param autoAck Если true, сообщения подтверждаются автоматически
@param exclusive Если true, очередь доступна только этому соединению
@param noLocal Если true, не доставлять сообщения от того же соединения
@param noWait Если true, не ждать подтверждения от сервера
@param args Дополнительные аргументы
@return Канал для получения сообщений и ошибку
@note Создает буферизированный канал для предотвращения блокировки при высокой нагрузке
*/
func (r *rabbitMQChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (AMQPDeliveryChannel, error) {
	raw_chan, err := r.ch.Consume(queue, consumer, autoAck, exclusive, noLocal, noWait, args)
	if err != nil {
		return nil, err
	}

	// !cap(raw_chan) обычно равен 0, так как канал в RabbitMQ не буферизирован. Это безопасно, но ничего не ускоряет
	// можно указать небольшой буфер, чтобы потребление не блокировалось при высокой нагрузке
	temp_chan := make(chan IAMQPDelivery, 50)

	go func() {
		defer close(temp_chan)
		for delivery := range raw_chan {
			temp_delivery := NewAMQPDelivery(delivery)
			temp_chan <- temp_delivery
		}
	}()

	return temp_chan, nil
}

/*
@brief Создает обменник с указанными параметрами
@param name Имя обменника
@param kind Тип обменника (direct, topic, fanout, headers)
@param durable Если true, обменник переживет перезапуск сервера
@param autoDelete Если true, обменник удалится когда не будет использоваться
@param internal Если true, обменник используется только для внутренней маршрутизации
@param noWait Если true, не ждать подтверждения от сервера
@param args Дополнительные аргументы
@return Ошибку при создании обменника
*/
func (r *rabbitMQChannel) ExchangeDeclare(name, kind string, durable, autoDelete, internal, noWait bool, args amqp.Table) error {
	return r.ch.ExchangeDeclare(name, kind, durable, autoDelete, internal, noWait, args)
}

/*
@brief Создает очередь с указанными параметрами
@param name Имя очереди (пустая строка для автогенерации)
@param durable Если true, очередь переживет перезапуск сервера
@param autoDelete Если true, очередь удалится когда не будет использоваться
@param exclusive Если true, очередь доступна только этому соединению
@param noWait Если true, не ждать подтверждения от сервера
@param args Дополнительные аргументы
@return Структуру очереди и ошибку
*/
func (r *rabbitMQChannel) QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error) {
	return r.ch.QueueDeclare(name, durable, autoDelete, exclusive, noWait, args)
}

/*
@brief Создает привязку между очередью и обменником
@param name Имя очереди
@param key Ключ маршрутизации
@param exchange Имя обменника
@param noWait Если true, не ждать подтверждения от сервера
@param args Дополнительные аргументы
@return Ошибку при привязке
*/
func (r *rabbitMQChannel) QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error {
	return r.ch.QueueBind(name, key, exchange, noWait, args)
}

/*
@brief Настраивает количество сообщений, которые могут быть не подтверждены
@param prefetchCount Максимальное количество не подтвержденных сообщений
@param prefetchSize Максимальный размер не подтвержденных сообщений в байтах
@param global Если true, настройка применяется ко всем каналам соединения
@return Ошибку при установке QoS
*/
func (r *rabbitMQChannel) Qos(prefetchCount, prefetchSize int, global bool) error {
	return r.ch.Qos(prefetchCount, prefetchSize, global)
}
