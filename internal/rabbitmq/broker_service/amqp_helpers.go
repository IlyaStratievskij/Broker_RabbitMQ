/*
amqp_helpers.go
Вспомогательные функции и типы для работы с AMQP

Этот файл содержит вспомогательные функции и типы, которые обеспечивают абстракцию
над AMQP операциями для улучшения тестируемости и гибкости кода.

Основные компоненты:
- Типы функций (QosType, ConsumeType, PublicType) для абстракции AMQP операций
- Переменные функций (ConsumeFunc, QosFunc, PublishFunc) для инъекции зависимостей
- Вспомогательные функции для работы с сообщениями и заголовками

Использование:
- Позволяет легко заменять реальные AMQP операции на моки в тестах
- Обеспечивает единообразный интерфейс для всех AMQP операций
- Упрощает тестирование компонентов, зависящих от AMQP

Все функции в этом файле предназначены для внутреннего использования
Изменение сигнатур функций может нарушить совместимость с тестами
*/
package broker_service

import (
	"context"

	"broker_client/internal/rabbitmq/domain"

	amqp "github.com/rabbitmq/amqp091-go"
)

type (
	QosType     func(prefetchCount, prefetchSize int, global bool) error
	ConsumeType func(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (domain.AMQPDeliveryChannel, error)
	PublicType  func(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
)

var (
	ConsumeFunc = func(ch domain.IAMQPChannel) ConsumeType {
		return ch.Consume
	}
	PublishFunc = func(ch domain.IAMQPChannel) PublicType {
		return ch.PublishWithContext
	}
	QosFunc = func(ch domain.IAMQPChannel) QosType {
		return ch.Qos
	}
)
