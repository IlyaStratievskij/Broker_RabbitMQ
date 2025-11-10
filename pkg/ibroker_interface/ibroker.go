package ibroker_interface

import (
	"context"
	"time"
)

/*
@brief Интерфейс контекста для обработки fire-and-forget сообщений
Предоставляет методы для управления жизненным циклом сообщений без возможности отправки ответа.
Используется в асинхронных паттернах обработки, где подтверждение получения не требует ответных данных.
Реализует context.Context для передачи логгера и управления отменой операций.
@param Ack() Подтверждает успешную обработку сообщения без отправки ответа
@param Nack() Отклоняет сообщение с возможностью повторной обработки через retry механизм
@param Reject() Окончательно отклоняет сообщение и перемещает в dead letter queue
@return context.Context Встроенный контекст для передачи логгера и управления отменой
@note Все методы должны вызываться для каждого полученного сообщения
@warning Невызов методов подтверждения приведет к накоплению необработанных сообщений
*/
type ConsumeContext interface {
	Ack() // Подтверждение обработки
	Nack()
	Reject()
	context.Context
}

/*
@brief Интерфейс контекста для обработки RPC сообщений с отправкой ответа
Расширяет базовый ConsumeContext возможностью отправки кастомного ответа отправителю.
Используется в синхронных RPC паттернах, где требуется немедленная отправка результата обработки.
Поддерживает как успешные ответы, так и структурированные ошибки обработки.
@param Ack(response) Подтверждает обработку и отправляет кастомный ответ отправителю
@param Nack() Отклоняет сообщение с retry логикой и отправкой ошибки в reply queue
@param Reject() Окончательно отклоняет сообщение с отправкой ошибки в reply queue
@return context.Context Встроенный контекст для передачи логгера и управления отменой
@note Ответ отправляется только если настроена reply_to_queue в конфигурации события
@warning Неправильная обработка ответов может привести к зависанию RPC запросов
*/
type ConsumeContextResponse interface {
	Ack(response any) // Подтверждение с кастомным ответом
	Nack()
	Reject()
	context.Context
}

/*
@brief Тип функции-обработчика для fire-and-forget сообщений
Определяет сигнатуру функции, которая будет вызываться при получении асинхронных сообщений.
Обработчик получает контекст для управления подтверждением и десериализованные данные сообщения.
Используется для обработки событий, не требующих немедленного ответа отправителю.
@param context Контекст для управления подтверждением сообщения и передачи логгера
@param payload Десериализованные данные сообщения в типизированном виде
@param headers Заголовки сообщения в виде map[string]string для дополнительной информации
@return void Обработчик не возвращает значений, результат передается через контекст
@note Обработчик должен обязательно вызвать один из методов контекста: Ack(), Nack() или Reject()
@warning Блокирующие операции в обработчике могут замедлить обработку других сообщений
*/
type ConsumeHandler[PayloadType any] func(context ConsumeContext, payload PayloadType, headers map[string]string)

/*
@brief Тип функции-обработчика для RPC сообщений с отправкой ответа
Определяет сигнатуру функции, которая будет вызываться при получении синхронных RPC запросов.
Обработчик получает контекст с возможностью отправки ответа и десериализованные данные запроса.
Используется для обработки запросов, требующих немедленного ответа с результатом обработки.
@param context Контекст для управления подтверждением и отправкой ответа отправителю
@param payload Десериализованные данные запроса в типизированном виде
@param headers Заголовки сообщения в виде map[string]string для дополнительной информации
@return void Обработчик не возвращает значений, ответ передается через context.Ack(response)
@note Обработчик должен вызвать Ack(response) для успешного ответа или Nack()/Reject() для ошибок
@warning Долгие операции в обработчике могут привести к таймауту RPC запроса
*/
type ConsumeHandlerResponse[PayloadType any] func(context ConsumeContextResponse, payload PayloadType, headers map[string]string)

/*
@brief Перечисление типов событий, поддерживаемых брокером
Определяет все возможные типы событий, которые могут быть опубликованы или на которые можно подписаться.
События используются для маршрутизации сообщений между сервисами и определения схемы взаимодействия.
Каждый тип события соответствует определенной бизнес-операции в системе.
@param EBrokerEventType Строковый идентификатор типа события
@return string Строковое представление типа события
@note Имена событий должны соответствовать конфигурации в JSON файле
@warning Изменение имен событий требует обновления конфигурации и всех сервисов
*/
type EBrokerEventType string

/*
@brief Перечисление сервисов, работающих с брокером
Определяет все сервисы в системе, которые используют брокер для обмена сообщениями.
Сервисы используются для определения прав доступа к событиям и валидации операций.
Каждый сервис имеет определенный набор событий, которые он может публиковать и на которые может подписываться.
@param EBrokerServices Строковый идентификатор сервиса
@return string Строковое представление имени сервиса
@note Имена сервисов должны соответствовать конфигурации в JSON файле
@warning Изменение имен сервисов требует обновления конфигурации и всех клиентов
*/
type EBrokerServices string

/*
@brief Интерфейс для создания каналов публикации и потребления сообщений
Предоставляет методы для создания каналов, которые используются для отправки и получения сообщений.
Является основным интерфейсом клиента брокера, обеспечивающим фабричный метод создания каналов.
Поддерживает graceful shutdown для корректного завершения работы с таймаутом.
@param NewConsumeChannel Создает канал для подписки на сообщения определенного типа события
@param NewProduceChannel Создает канал для публикации сообщений определенного типа события
@param Close Выполняет graceful shutdown клиента с ожиданием завершения активных операций
@return IBrokerClientConsumeChannel Канал для потребления сообщений
@return IBrokerClientProduceChannel Канал для публикации сообщений
@return error Ошибка при создании канала или закрытии клиента
@note Каждый канал должен быть закрыт после использования для освобождения ресурсов
@warning Создание каналов во время shutdown может быть заблокировано
*/
type IBrokerClient interface {
	NewConsumeChannel(event_type EBrokerEventType) (IBrokerClientConsumeChannel, error)
	NewProduceChannel(event_type EBrokerEventType) (IBrokerClientProduceChannel, error)
	Close(ctx context.Context, timeout time.Duration) error
}

/*
@brief Базовый интерфейс для всех типов каналов брокера
Определяет общие методы для всех каналов, включая закрытие соединения.
Является базовым интерфейсом для всех каналов брокера, обеспечивающим единообразное управление ресурсами.
Все каналы должны реализовывать этот интерфейс для корректного освобождения ресурсов.
@param Close Закрывает канал и освобождает связанные ресурсы
@return error Ошибка при закрытии канала
@note Все каналы должны быть закрыты после использования для предотвращения утечек ресурсов
@warning Незакрытые каналы могут привести к утечкам памяти и соединений
*/
type IBrokerClientChannel interface {
	Close() error
}

/*
@brief Интерфейс канала для подписки на сообщения и их обработки
Расширяет базовый интерфейс канала функциональностью потребления сообщений.
Предоставляет доступ к клиенту брокера для получения конфигурации и управления жизненным циклом.
Используется для создания потребителей сообщений определенного типа события.
@param Client Возвращает ссылку на клиент брокера для доступа к конфигурации
@return IBrokerClient Ссылка на клиент брокера
@note Наследует методы закрытия от IBrokerClientChannel
@warning Канал должен быть закрыт после завершения потребления сообщений
*/
type IBrokerClientConsumeChannel interface {
	IBrokerClientChannel
	Client() IBrokerClient
}

/*
@brief Интерфейс канала для отправки сообщений в брокер
Расширяет базовый интерфейс канала функциональностью публикации сообщений.
Предоставляет доступ к клиенту брокера для получения конфигурации и управления жизненным циклом.
Используется для публикации сообщений определенного типа события в соответствующие очереди.
@param Client Возвращает ссылку на клиент брокера для доступа к конфигурации
@return IBrokerClient Ссылка на клиент брокера
@note Наследует методы закрытия от IBrokerClientChannel
@warning Канал должен быть закрыт после завершения публикации сообщений
*/
type IBrokerClientProduceChannel interface {
	IBrokerClientChannel
	Client() IBrokerClient
}

const (
	// API Authz Roles Events
	BrokerEventApiAuthzRolesCreate EBrokerEventType = "api_authz_roles_create"
	BrokerEventApiAuthzRolesRead   EBrokerEventType = "api_authz_roles_read"
	BrokerEventApiAuthzRolesUpdate EBrokerEventType = "api_authz_roles_update"
	BrokerEventApiAuthzRolesDelete EBrokerEventType = "api_authz_roles_delete"

	// API Authz Users Rejection Events
	BrokerEventApiAuthzUsersRejectionCreate EBrokerEventType = "api_authz_users_rejection_create"
	BrokerEventApiAuthzUsersRejectionRead   EBrokerEventType = "api_authz_users_rejection_read"
	BrokerEventApiAuthzUsersRejectionDelete EBrokerEventType = "api_authz_users_rejection_delete"

	// API Authz Roles Permissions Events
	BrokerEventApiAuthzRolesPermissionsRead   EBrokerEventType = "api_authz_roles_permissions_read"
	BrokerEventApiAuthzRolesPermissionsUpdate EBrokerEventType = "api_authz_roles_permissions_update"

	// API Authz System Functions Events
	BrokerEventApiAuthzSystemFunctionsRead EBrokerEventType = "api_authz_system_functions_read"

	// API Authz Users By ID Events
	BrokerEventApiAuthzUsersByIdDelete EBrokerEventType = "api_authz_users_by_id_delete"
	BrokerEventApiAuthzUsersByIdCreate EBrokerEventType = "api_authz_users_by_id_create"

	// API Authz Roles Info Events
	BrokerEventApiAuthzRolesInfoRead  EBrokerEventType = "api_authz_roles_info_read"
	BrokerEventApiAuthzRolesChildRead EBrokerEventType = "api_authz_roles_child_read"
	BrokerEventApiAuthzRolesUsersRead EBrokerEventType = "api_authz_roles_users_read"

	// API Authz Users Roles Events
	BrokerEventApiAuthzUsersRolesRead EBrokerEventType = "api_authz_users_roles_read"

	// API Authn Users Events
	BrokerEventApiAuthnUsersCreate EBrokerEventType = "api_authn_users_create"
	BrokerEventApiAuthnUsersRead   EBrokerEventType = "api_authn_users_read"
	BrokerEventApiAuthnUsersUpdate EBrokerEventType = "api_authn_users_update"
	BrokerEventApiAuthnUsersDelete EBrokerEventType = "api_authn_users_delete"
	BrokerEventApiAuthnUsersLogout EBrokerEventType = "api_authn_users_logout"

	// API Authn Users Selected Events
	BrokerEventApiAuthnUsersSelectedRead EBrokerEventType = "api_authn_users_selected_read"
	BrokerEventApiAuthnUser              EBrokerEventType = "api_authn_user"

	// Authn -> Authz Session Events
	BrokerEventAuthnAuthzSessionCreated  EBrokerEventType = "authn_authz_session_created"
	BrokerEventAuthnAuthzSessionCanceled EBrokerEventType = "authn_authz_session_canceled"

	// Authz -> Authn Session Events
	BrokerEventAuthzAuthnSessionRead EBrokerEventType = "authz_authn_session_read"

	// Authz -> Authn Users Events
	BrokerEventAuthzAuthnAllUsersRead      EBrokerEventType = "authz_authn_all_users_read"
	BrokerEventAuthzAuthnSelectedUsersRead EBrokerEventType = "authz_authn_selected_users_read"
)

const (
	BrokerAuthzService       EBrokerServices = "AuthzService"
	BrokerAuthnService       EBrokerServices = "AuthnService"
	BrokerInternalApiService EBrokerServices = "InternalApi"
)
