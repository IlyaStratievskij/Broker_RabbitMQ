package domain

import amqp "github.com/rabbitmq/amqp091-go"

/*
@brief Структура для работы с доставленным сообщением RabbitMQ
Инкапсулирует amqp.Delivery и реализует интерфейс IAMQPDelivery.
Предоставляет обертку над стандартным AMQP доставленным сообщением для обеспечения тестируемости.
Структура управляет доступом к данным сообщения и методам подтверждения.
@param delivery Стандартная структура AMQP доставленного сообщения
@return rabbitMQDelivery Структура обертки AMQP доставленного сообщения
@note Реализует интерфейс IAMQPDelivery для обеспечения совместимости
@warning Сообщение должно быть подтверждено для завершения обработки
*/
type rabbitMQDelivery struct {
	delivery amqp.Delivery
}

// гарантия того, что при несовпадении сигнатур компилятор сразу выдаст ошибку
var _ IAMQPDelivery = (*rabbitMQDelivery)(nil)

/*
@brief Фабричная функция для создания обертки AMQP доставки
Создает обертку над стандартным AMQP доставленным сообщением.
Функция обеспечивает преобразование стандартного типа в интерфейс для унификации работы.
@param del Оригинальная структура amqp.Delivery
@return IAMQPDelivery Интерфейс обертки доставленного сообщения
@note Функция используется для преобразования стандартных типов в интерфейсы
@warning Переданная структура должна быть валидной AMQP доставкой
*/
func NewAMQPDelivery(del amqp.Delivery) IAMQPDelivery {
	return &rabbitMQDelivery{delivery: del}
}

/*
@brief Подтверждает успешную обработку сообщения
@param multiple Если true, подтверждает все сообщения до текущего включительно
@return Ошибку при подтверждении
*/
func (w *rabbitMQDelivery) Ack(multiple bool) error {
	return w.delivery.Ack(multiple)
}

/*
@brief Отклоняет сообщение с возможностью повторной постановки в очередь
@param multiple Если true, отклоняет все сообщения до текущего включительно
@param requeue Если true, сообщение будет возвращено в очередь для повторной обработки
@return Ошибку при отклонении
*/
func (w *rabbitMQDelivery) Nack(multiple, requeue bool) error {
	return w.delivery.Nack(multiple, requeue)
}

/*
@brief Отклоняет сообщение с возможностью повторной постановки в очередь
@param requeue Если true, сообщение будет возвращено в очередь для повторной обработки
@return Ошибку при отклонении
*/
func (w *rabbitMQDelivery) Reject(requeue bool) error {
	return w.delivery.Reject(requeue)
}

/*
@brief Возвращает ID для сопоставления запроса и ответа
@return Строка с идентификатором корреляции
*/
func (w *rabbitMQDelivery) CorrelationId() string {
	return w.delivery.CorrelationId
}

/*
@brief Возвращает таблицу заголовков сообщения
@return amqp.Table с заголовками
*/
func (w *rabbitMQDelivery) Headers() amqp.Table {
	return w.delivery.Headers
}

/*
@brief Возвращает имя очереди для отправки ответа (для RPC)
@return Строка с именем очереди ответа
*/
func (w *rabbitMQDelivery) ReplyTo() string {
	return w.delivery.ReplyTo
}

/*
@brief Возвращает MIME-тип содержимого сообщения
@return Строка с типом содержимого
*/
func (w *rabbitMQDelivery) ContentType() string {
	return w.delivery.ContentType
}

/*
@brief Возвращает содержимое сообщения в виде байтов
@return Слайс байтов с содержимым
*/
func (w *rabbitMQDelivery) Body() []byte {
	return w.delivery.Body
}
