# Broker Client Library

[![Go Version](https://img.shields.io/badge/Go-1.21+-blue.svg)](https://golang.org/)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3.10+-green.svg)](https://www.rabbitmq.com/)

## 📋 Содержание

- [1. Введение](#1-введение)
- [2. Архитектура](#2-архитектура)
- [3. Структура проекта](#3-структура-проекта)
- [4. Пример кода](#4-пример-кода)
- [5. Ограничения, допущения, обработка ошибок](#5-ограничения-допущения-обработка-ошибок)
- [6. API функций](#6-api-функций)
- [7. Структура данных](#7-структура-данных)
- [8. Описание кода](#8-описание-кода)
- [9. Инструкции по сборке и использованию](#9-инструкции-по-сборке-и-использованию)
- [10. Возможные расширения](#10-возможные-расширения)
- [11. Мониторинг и логирование](#11-мониторинг-и-логирование)
- [12. Производительность и масштабирование](#12-производительность-и-масштабирование)
- [13. Тестирование](#13-тестирование)
- [14. Todo](#14-todo)

---

## 1. Введение

**Broker Client Library** — это высокоуровневая Go-библиотека для работы с RabbitMQ, предоставляющая простой и надежный интерфейс для реализации Request-Reply паттерна (RPC-запросов), обработки событий и управления сообщениями в микросервисной архитектуре.

### 🎯 Основные возможности

- **RPC-запросы с ожиданием ответов (Request-Reply)** — блокирующий API с ожиданием ответа через reply-очередь
- **Fire-and-forget сообщения** — асинхронная отправка без ожидания ответа
- **Автоматическая retry-логика** — повторные попытки обработки неуспешных сообщений
- **Dead Letter Queues** — изоляция проблемных сообщений для анализа
- **Типизированные интерфейсы** — безопасная работа с данными через generics
- **Конфигурация через JSON** — гибкая настройка exchanges, queues и событий
- **Graceful shutdown** — корректное завершение работы с освобождением ресурсов и ожиданием завершения активных задач
- **Безопасная обработка nil** — защита от паники при работе с nil-значениями
- **Кастомные ответы** — поддержка отправки пользовательских структур данных в ответах RPC
- **Clean Architecture** — четкое разделение на слои: интерфейсы, домен, сервисы, модели
- **Dependency Injection** — использование интерфейсов для тестируемости и гибкости
- **Доменная абстракция** — полная абстракция над AMQP для возможности замены реализации

### 🏢 Поддерживаемые сервисы

- [**AuthzService**](http://gitlab.bolid.ru/orion_video_3/authz) — управление правилами авторизации (RBAC, ABAC), обработка запросов на управление ролями и отказами пользователей, подписка на события пользователей и сессий
- **AuthnService** — управление пользователями, аутентификацией и сессиями, публикация событий о пользователях и сессиях
- **InternalApi** — API для маршрутизации запросов и публикации событий управления ролями, пользователями и отказами

### 🔧 Технологический стек

- **Go 1.21+** — основной язык программирования
- **RabbitMQ 3.10-management** — брокер сообщений
- **AMQP 0.9.1** — протокол обмена сообщениями
- **JSON** — сериализация данных
- **UUID** — генерация уникальных идентификаторов correlation_id

### ⚡ Ключевые особенности реализации

1. **Два режима работы:**
   - `SendMessageResponse` / `ConsumeMessageResponse` — для Request-Reply паттерна с блокирующим ожиданием ответов
   - `SendMessage` / `ConsumeMessage` — для fire-and-forget асинхронных сообщений

2. **⚠️ КРИТИЧЕСКИ ВАЖНО: Безопасность потоков**
   - **1 канал = 1 консьюмер**: Каждый канал должен использоваться только одним консьюмером
   - **1 канал = 1 продюсер**: Каждый канал должен использоваться только одним продюсером
   - **НЕ создавайте несколько консьюмеров на одном канале** — это приведет к race conditions
   - **НЕ используйте один канал для разных типов событий** — создавайте отдельные каналы
   - **Правило**: Для каждого типа события создавайте отдельный канал

3. **Кастомные ответы в RPC:**
   - Метод `Ack(response any)` в `ConsumeContextResponse` позволяет отправлять структурированные ответы
   - Пример: `ctx.Ack(CreateRoleResponse{RoleID: "123", Status: "success"})`

4. **Graceful Shutdown:**
   - Полная реализация с `sync.WaitGroup`, `atomic.Bool` и `context.Context`
   - Защита от гонки данных при завершении через `sync.Once`
   - Автоматическое отслеживание активных задач через `AddTask()`/`DoneTask()`
   - Блокировка новых операций через `IsShuttingDown()` проверки
   - Настраиваемый таймаут ожидания завершения активных задач

5. **Имя модуля:**
   - В `go.mod` указан модуль `broker_client`
   - Импорты: `import "broker_client/pkg/rabbitmq"`

6. **Актуальные сервисы:**
   - `AuthzService` — подписывается на события пользователей и сессий от AuthnService, обрабатывает Request-Reply запросы управления ролями и отказами пользователей
   - `AuthnService` — публикует события о пользователях и сессиях, обрабатывает Request-Reply запросы управления пользователями и специфичными операциями, подписывается на события сессий от AuthzService
   - `InternalApi` — только публикует Request-Reply запросы на управление ролями, пользователями, отказами пользователей и специфичными операциями

7. **События:**
   - Все события начинаются с `api_`, `authn_authz_` или `authz_authn_` префикса
   - Примеры: `api_authz_roles_create`, `api_authn_users_create`, `authn_authz_session_created`, `authz_authn_session_read`

8. **Конфигурация:**
   - Все настройки в `rabbitmq_queue_config.json`
   - Каждое событие имеет основную очередь, retry-очередь, DLQ и reply-очередь
   - Retry TTL: 5000ms, DLQ TTL: 7 дней
   - Max retries: 3 (по умолчанию)
   - Consumer prefetch: 50 (по умолчанию)

---

## 2. Архитектура

### 🏗️ Общая архитектура

```
┌─────────────────┐    ┌─────────────────┐    ┌──────────────────┐
│   AuthzService  │    │  AuthnService   │    │ InternalApi      │
│  (Consumer)     │    │(Pub & Consumer) │    │   (Producer)     │
│ ┌─────────────┐ │    │ ┌─────────────┐ │    │ ┌─────────────┐  │
│ │Broker Client│ │    │ │Broker Client│ │    │ │Broker Client│  │
│ └─────────────┘ │    │ └─────────────┘ │    │ └─────────────┘  │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬────────┘
          │                      │                      │
          └──────────────────────┼──────────────────────┘
                                 │
                   ┌─────────────┴───────────────┐
                   │        RabbitMQ             │
                   │                             │
                   │ ┌─────────────────────────┐ │
                   │ │     Exchanges           │ │
                   │ │(authn, api, retry, dead)│ │
                   │ └─────────────────────────┘ │
                   │ ┌─────────────────────────┐ │
                   │ │      Queues             │ │
                   │ │ (main, retry, dead,     │ │
                   │ │      reply)             │ │
                   │ └─────────────────────────┘ │
                   └─────────────────────────────┘
```

### 🧩 Компоненты системы

#### ⚠️ КРИТИЧЕСКИ ВАЖНО: Архитектурные принципы безопасности потоков
- **Изоляция каналов**: Каждый тип события использует отдельный канал
- **1 канал = 1 консьюмер**: НЕ создавайте несколько консьюмеров на одном канале
- **1 канал = 1 продюсер**: НЕ используйте один канал для разных продюсеров
- **Graceful shutdown**: Все операции отслеживаются через `sync.WaitGroup`
- **Атомарные операции**: Использование `atomic.Bool` для флагов состояния

#### 1. **Интерфейсный слой** (`pkg/ibroker_interface/`)
- `IBrokerClient` — основной интерфейс клиента для создания каналов
- `IBrokerClientConsumeChannel` — интерфейс канала для потребления сообщений
- `IBrokerClientProduceChannel` — интерфейс канала для публикации сообщений
- `ConsumeContext` — интерфейс контекста для fire-and-forget сообщений (методы: Ack, Nack, Reject)
- `ConsumeContextResponse` — интерфейс контекста для RPC с ответом (методы: Ack(response), Nack, Reject)
- `EBrokerEventType` — тип для событий (api_role_create, authn_user_create и т.д.)
- `EBrokerServices` — тип для сервисов (AuthzService, AuthnService, InternalApi)

#### 2. **Доменный слой** (`internal/rabbitmq/domain/`)
- `IAMQPConnection` — интерфейс для AMQP соединения
- `IAMQPChannel` — интерфейс для AMQP канала
- `IAMQPDelivery` — интерфейс для AMQP доставки сообщений
- `AMQPDeliveryChannel` — интерфейс для канала доставки сообщений
- Абстракция над RabbitMQ для тестируемости и гибкости

#### 3. **Конфигурационный слой** (`internal/rabbitmq/config/`, `internal/rabbitmq/models/`)
- Загрузка и валидация JSON-конфигурации
- Модели данных для exchanges, queues, event types и services
- Поддержка retry-очередей и dead letter queues

#### 4. **Сервисный слой** (`internal/rabbitmq/broker_service/`)
- `RabbitMQClient` — основной клиент с управлением соединением
- `RabbitMQConsumeChannel` — канал потребления с обработкой ошибок
- `RabbitMQProduceChannel` — канал публикации с подтверждениями
- Автоматическая инициализация exchanges и queues
- **Graceful Shutdown механизм:**
  - `Shutdown(ctx)` — корректное завершение работы с таймаутом
  - `AddTask()`/`DoneTask()` — отслеживание активных задач через `sync.WaitGroup`
  - `IsShuttingDown()` — проверка состояния shutdown через `atomic.Bool`
  - `sync.Once` — гарантия однократного выполнения shutdown
  - `CloseFunc` — настраиваемая функция закрытия соединения

#### 5. **Слой моков** (`internal/rabbitmq/mocks/`)
- `amqp_mocks.go` — моки для тестирования AMQP интерфейсов
- Поддержка unit-тестирования без реального RabbitMQ
- Реализация интерфейсов `IAMQPConnection`, `IAMQPChannel`, `IAMQPDelivery`

#### 6. **Функциональный слой** (`pkg/rabbitmq/`)
- `SendMessageResponse` — отправка RPC-запросов с ожиданием ответа
- `ConsumeMessageResponse` — подписка на события с обработкой ошибок
- `SendMessage` — отправка fire-and-forget сообщений
- `ConsumeMessage` — подписка на fire-and-forget события
- Автоматическая retry-логика и обработка dead letter queues
- `NewRabbitMQClient` — фабричная функция для создания клиента

---

## 3. Структура проекта

```
broker_client/
├── internal/                      # Внутренние пакеты
│   └── rabbitmq/                  # Реализация RabbitMQ
│       ├── broker_service/        # Основные сервисы
│       │   ├── broker_struct_rmq.go      # Основная структура клиента
│       │   ├── channels.go               # Управление каналами
│       │   ├── exchange_initializator.go # Инициализация exchanges
│       │   ├── queue_initializator.go    # Инициализация очередей
│       │   ├── graceful_shutdown.go      # Graceful shutdown логика
│       │   └── amqp_helpers.go          # Вспомогательные функции AMQP
│       ├── config/                # Конфигурация
│       │   └── broker_config.go
│       ├── domain/                # Доменные интерфейсы
│       │   ├── amqp_connection.go
│       │   ├── amqp_channel.go
│       │   ├── amqp_delivery.go
│       │   └── amqp_interfaces.go
│       ├── mocks/                 # Моки для тестирования
│       │   └── amqp_mocks.go
│       └── models/                # Модели данных
│           └── broker_models.go
├── pkg/                          # Публичные пакеты
│   ├── ibroker_interface/        # Интерфейсы
│   │   └── ibroker.go
│   └── rabbitmq/                 # Основные функции
│       ├── broker_init.go        # Инициализация клиента
│       ├── broker_send.go        # Отправка сообщений (RPC и fire-and-forget)
│       └── broker_consume.go     # Потребление сообщений
├── rabbitmq_broker_data/         # Данные RabbitMQ (Mnesia)
├── rabbitmq_queue_config.json   # Конфигурационный файл
├── go.mod                        # Зависимости Go
├── go.sum                        # Хеши зависимостей
└── README.md                     # Документация
```

### 📁 Описание директорий

- **`internal/`** — внутренние пакеты, не предназначенные для внешнего использования
  - **`internal/rabbitmq/broker_service/`** — основная реализация клиента:
    - `graceful_shutdown.go` — механизм корректного завершения работы с WaitGroup и atomic
    - `channels.go` — управление каналами потребления и публикации
    - `amqp_helpers.go` — вспомогательные функции для работы с AMQP
  - **`internal/rabbitmq/domain/`** — доменные интерфейсы для абстракции AMQP
  - **`internal/rabbitmq/mocks/`** — моки для unit-тестирования
  - **`internal/rabbitmq/config/`** — загрузка конфигурации
  - **`internal/rabbitmq/models/`** — модели данных
- **`pkg/`** — публичные пакеты, которые могут использоваться другими проектами
  - **`pkg/ibroker_interface/`** — публичные интерфейсы
  - **`pkg/rabbitmq/`** — высокоуровневое API для работы с RabbitMQ
- **`rabbitmq_broker_data/`** — данные Mnesia для RabbitMQ (создаются автоматически)

---

## 4. Пример кода

### 🚀 Быстрый старт

#### ⚠️ КРИТИЧЕСКИ ВАЖНО: Безопасность потоков
- **1 канал = 1 консьюмер**: НЕ создавайте несколько консьюмеров на одном канале
- **1 канал = 1 продюсер**: НЕ используйте один канал для разных продюсеров
- **Изоляция каналов**: Каждый тип события должен использовать отдельный канал
- **Правильный подход**: Создавайте отдельный канал для каждого типа события

#### ⚠️ ВАЖНО: Тип события
- **Обязательно использовать константу** из пакета `ibroker_interface`, а не строку
- Все типы событий определены как константы типа `EBrokerEventType`
- Строки в качестве типа события не принимаются и приведут к ошибке компиляции

#### Producer (InternalApi - отправка RPC-запросов)

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"
    "time"

    ibroker "broker_client/pkg/ibroker_interface"
    broker_rmq "broker_client/pkg/rabbitmq"
)

type CreateRoleRequest struct {
    RoleName    string   `json:"role_name"`
    Permissions []string `json:"permissions"`
    Description string   `json:"description"`
    RequestID   string   `json:"request_id"`
}

type CreateRoleResponse struct {
    RoleID      string    `json:"role_id"`
    RoleName    string    `json:"role_name"`
    CreatedAt   time.Time `json:"created_at"`
    Status      string    `json:"status"`
    Message     string    `json:"message"`
    ProcessedBy string    `json:"processed_by"`
}

func main() {
    // Создаем клиент для InternalApi (публикует Request-Reply запросы)
    client, err := broker_rmq.NewRabbitMQClient(string(ibroker.BrokerInternalApiService), "amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatalf("Failed to create client: %v", err)
    }
    defer func() {
        if err := client.Close(context.Background(), 10*time.Second); err != nil {
            log.Printf("Shutdown error: %v", err)
        }
    }()

    // Создаем канал для публикации
    // ⚠️ ВАЖНО: 1 канал = 1 продюсер для безопасности потоков
    produceChannel, err := client.NewProduceChannel(ibroker.BrokerEventApiRolesCreate)
    if err != nil {
        log.Fatalf("Failed to create produce channel: %v", err)
    }
    defer produceChannel.Close()

    // Подготовка RPC-запроса
    request := CreateRoleRequest{
        RoleName:    "admin",
        Permissions: []string{"read", "write", "delete"},
        Description: "Administrator role",
        RequestID:   fmt.Sprintf("req-%d", time.Now().Unix()),
    }

    headers := map[string]string{
        "producer": "api_internal",
        "version":  "1.0",
    }

    // Контекст необходимый для будущего логгера, пока создаём базовый и не используем
    ctx := context.Background()

    response, err := broker_rmq.SendMessageResponse[CreateRoleRequest, CreateRoleResponse](
        produceChannel,
        ctx,
        request,
        headers,
        30*time.Second,
    )
    if err != nil {
        log.Fatalf("Failed to send request: %v", err)
    }

    fmt.Printf("✅ Role created: %s (ID: %s)\n", response.RoleName, response.RoleID)
    fmt.Printf("Message: %s\n", response.Message)
}
```

#### Consumer (AuthzService - обработка RPC-запросов с кастомным ответом)

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    ibroker "broker_client/pkg/ibroker_interface"
    broker_rmq "broker_client/pkg/rabbitmq"
)

type CreateRoleRequest struct {
    RoleName    string   `json:"role_name"`
    Permissions []string `json:"permissions"`
    Description string   `json:"description"`
    RequestID   string   `json:"request_id"`
}

type CreateRoleResponse struct {
    RoleID      string    `json:"role_id"`
    RoleName    string    `json:"role_name"`
    CreatedAt   time.Time `json:"created_at"`
    Status      string    `json:"status"`
    Message     string    `json:"message"`
    ProcessedBy string    `json:"processed_by"`
}

func main() {
    // Создаем клиент для AuthzService (обрабатывает Request-Reply запросы управления ролями)
    client, err := broker_rmq.NewRabbitMQClient(string(ibroker.BrokerAuthzService), "amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatalf("Failed to create client: %v", err)
    }
    defer func() {
        if err := client.Close(context.Background(), 10*time.Second); err != nil {
            log.Printf("Shutdown error: %v", err)
        }
    }()

    // Создаем канал для потребления
    // ⚠️ ВАЖНО: 1 канал = 1 консьюмер для безопасности потоков
    consumeChannel, err := client.NewConsumeChannel(ibroker.BrokerEventApiRolesCreate)
    if err != nil {
        log.Fatalf("Failed to create consume channel: %v", err)
    }
    defer consumeChannel.Close()

    // Обработчик RPC-запросов с кастомным ответом
    messageHandler := func(ctx ibroker.ConsumeContextResponse, request CreateRoleRequest, headers map[string]string) {
        fmt.Printf("📨 Received RPC request: %s\n", request.RoleName)

        // Бизнес-логика
        time.Sleep(1 * time.Second)

        // Создаем кастомный ответ
        response := CreateRoleResponse{
            RoleID:      fmt.Sprintf("role-id-%d", time.Now().Unix()),
            RoleName:    request.RoleName,
            CreatedAt:   time.Now(),
            Status:      "success",
            Message:     fmt.Sprintf("Role '%s' created successfully!", request.RoleName),
            ProcessedBy: "AuthzService",
        }

        // Отправляем кастомный ответ обратно Internal API
        ctx.Ack(response)
    }

    // Подписываемся на события создания ролей (запускается постоянная подписка)
    if err := broker_rmq.ConsumeMessageResponse[CreateRoleRequest](
        consumeChannel,
        context.Background(),
        messageHandler,
    ); err != nil {
        log.Fatalf("Failed to consume: %v", err)
    }

    fmt.Println("✅ Consumer started, waiting for messages...")
    // ⚠️ ВАЖНО: select {} блокирует программу — обработка будет продолжаться бесконечно
    // Для остановки используйте graceful shutdown через client.Close()
    select {} // Блокируем выход программы
}
```

#### Graceful Shutdown (Producer и Consumer)

```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"
    "os/signal"
    "syscall"
    "time"

    ibroker "broker_client/pkg/ibroker_interface"
    broker_rmq "broker_client/pkg/rabbitmq"
)

type CreateRoleRequest struct {
    RoleName    string   `json:"role_name"`
    Permissions []string `json:"permissions"`
    Description string   `json:"description"`
}

type CreateRoleResponse struct {
    RoleID      string    `json:"role_id"`
    Status      string    `json:"status"`
    Message     string    `json:"message"`
    ProcessedBy string    `json:"processed_by"`
}

func main() {
    // Создаем клиент
    client, err := broker_rmq.NewRabbitMQClient("AuthzService", "amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatalf("Failed to create client: %v", err)
    }

    // Создаем канал для потребления
    // ⚠️ ВАЖНО: 1 канал = 1 консьюмер для безопасности потоков
    consumeChannel, err := client.NewConsumeChannel(ibroker.BrokerEventApiRolesCreate)
    if err != nil {
        log.Fatalf("Failed to create consume channel: %v", err)
    }
    // ⚠️ НЕ закрываем канал вручную — он закроется автоматически через client.Close()

    // Создаем контекст для будущего логгера
    ctx := context.Background()

    // Обработчик сообщений
    messageHandler := func(ctx ibroker.ConsumeContextResponse, request CreateRoleRequest, headers map[string]string) {
        fmt.Printf("📨 Processing: %s\n", request.RoleName)
        time.Sleep(2 * time.Second) // Имитация работы

        response := CreateRoleResponse{
            RoleID:      fmt.Sprintf("role-%d", time.Now().Unix()),
            Status:      "success",
            Message:     fmt.Sprintf("Role '%s' processed", request.RoleName),
            ProcessedBy: "AuthzService",
        }
        ctx.Ack(response)
        fmt.Printf("✅ Completed: %s\n", request.RoleName)
    }

    // Подписываемся на события
    if err := broker_rmq.ConsumeMessageResponse[CreateRoleRequest](
        consumeChannel,
        ctx,
        messageHandler,
    ); err != nil {
        log.Fatalf("Failed to start consumer: %v", err)
    }

    fmt.Println("✅ Consumer started, waiting for messages...")
    fmt.Println("Press Ctrl+C to trigger graceful shutdown")

    // Настройка обработки сигналов завершения
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

    // Ожидание сигнала завершения
    <-sigChan
    fmt.Println("\n🛑 Shutdown signal received!")

    // Graceful shutdown с таймаутом 10 секунд
    fmt.Println("🔄 Initiating graceful shutdown...")
    if err := client.Close(ctx, 10*time.Second); err != nil {
        log.Printf("❌ Shutdown error: %v", err)
    } else {
        fmt.Println("✅ Shutdown completed successfully!")
    }
}
```

**Как работает Graceful Shutdown:**

1. **Обработка сигналов** — перехватывает SIGINT (Ctrl+C) и SIGTERM
2. **Отмена контекста** — останавливает прием новых сообщений
3. **Ожидание завершения** — дает время активным задачам завершиться
4. **Close** — вызывает shutdown с таймаутом:
   - Устанавливает флаг `shuttingDown` через `atomic.Bool` (блокирует новые задачи)
   - Отменяет `shutdownCtx` для уведомления активных горутин
   - Ждет завершения всех активных задач через `sync.WaitGroup`
   - Использует `sync.Once` для гарантии однократного выполнения
   - **Автоматически закрывает ВСЕ созданные каналы** (и consume, и produce)
   - Закрывает соединение с RabbitMQ через `CloseFunc` или `Close()`

**⚠️ ВАЖНО: При вызове `client.Close()`:**
- **Закрывается соединение с RabbitMQ** (строка 70-78 в graceful_shutdown.go)
- При закрытии соединения RabbitMQ автоматически закрывает все связанные каналы (стандартное поведение AMQP)
- Все созданные каналы закрываются автоматически через закрытие соединения
- НЕ нужно вызывать `channel.Close()` вручную
- Все горутины обработчиков получат сигнал о завершении через отмену контекста
- Graceful shutdown гарантирует, что текущие обработчики завершат работу до закрытия каналов

---

### 🔄 Полный пример с обработкой ошибок

```go
package main

import (
    "context"
    "fmt"
    "log"
    "strings"
    "time"

    "broker_client/pkg/rabbitmq"
    ibroker "broker_client/pkg/ibroker_interface"
)

func main() {
    // Создание клиента с обработкой ошибок
    client, err := broker_rmq.NewRabbitMQClient("AuthzService", "amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatalf("Failed to create client: %v", err)
    }
    defer func() {
        if err := broker_rmq.CloseRabbitMQClient(context.Background(), client); err != nil {
            log.Printf("Shutdown error: %v", err)
        }
    }()

    // Отправка RPC-запроса
    if err := sendRPCRequest(client); err != nil {
        handleBrokerErrors(err)
    }

    // Обработка сообщений
    if err := consumeMessages(client); err != nil {
        handleBrokerErrors(err)
    }
}

func handleBrokerErrors(err error) {
    switch {
    case strings.Contains(err.Error(), "channel is nil"):
        log.Println("❌ Передан nil-канал")
    case strings.Contains(err.Error(), "not found in Publishes"):
        log.Println("❌ Событие не настроено для публикации")
    case strings.Contains(err.Error(), "not found in config"):
        log.Println("❌ Очередь не найдена в конфигурации")
    case strings.Contains(err.Error(), "marshal payload"):
        log.Println("❌ Ошибка сериализации данных")
    case strings.Contains(err.Error(), "timeout waiting reply"):
        log.Println("❌ Таймаут ожидания ответа")
    case strings.Contains(err.Error(), "connection refused"):
        log.Println("❌ RabbitMQ недоступен")
    default:
        log.Printf("❌ Неизвестная ошибка: %v", err)
    }
}
```

---

## 5. Ограничения, допущения, обработка ошибок

### ⚠️ Ограничения

#### 5.1 Технические ограничения
- **Go 1.21+** — минимальная версия Go
- **RabbitMQ 3.10-management** — минимальная версия RabbitMQ
- **Память** — ограничена размером очередей
- **TTL сообщений** — максимальное время жизни 7 дней в dead letter queue
- **Retry попытки** — максимум 3 попытки по умолчанию

#### 5.2 Архитектурные ограничения
- **Request-Reply RPC** — только один ответ на запрос (паттерн Request-Reply, блокирующий для клиента)
- **Порядок сообщений** — не гарантируется в retry-очередях
- **Транзакции** — не поддерживаются (только подтверждения)
- **Кластеризация** — требует дополнительной настройки
- **Тип события** — обязательно использовать константу из `ibroker_interface`, строки не принимаются
  ```go
  // ❌ НЕПРАВИЛЬНО — передача строки
  channel, err := client.NewProduceChannel("api_authz_roles_create")

  // ✅ ПРАВИЛЬНО — использование константы
  channel, err := client.NewProduceChannel(ibroker.BrokerEventApiAuthzRolesCreate)
  ```

#### 5.2.1 ⚠️ КРИТИЧЕСКИЕ ограничения безопасности потоков
- **1 канал = 1 консьюмер**: НЕ создавайте несколько консьюмеров на одном канале
- **1 канал = 1 продюсер**: НЕ используйте один канал для разных продюсеров
- **Изоляция каналов**: Каждый тип события должен использовать отдельный канал
- **Race conditions**: Нарушение этих правил приведет к неопределенному поведению
- **Правильный подход**: Создавайте отдельный канал для каждого типа события

### 🎯 Допущения

#### 5.3 Предположения о данных
- **JSON формат** — все сообщения сериализуются в JSON
- **UTF-8 кодировка** — все строки в UTF-8
- **Типизация** — использование generics для безопасности типов
- **Корреляция** — каждый RPC-запрос имеет уникальный correlation_id

#### 5.4 Предположения о поведении
- **Idempotency** — обработчики должны быть идемпотентными
- **Graceful shutdown** — сервисы корректно завершают работу
- **Error handling** — ошибки логируются и обрабатываются
- **Resource cleanup** — ресурсы освобождаются при завершении

### 🚨 Обработка ошибок

#### 5.5 Типы ошибок

```go
// 1. Ошибки соединения
err := amqp.Dial("amqp://invalid:5672/")
// Возвращает: "rabbitmq dial failed: dial tcp: connection refused"

// 2. Ошибки каналов
var channel IBrokerClientProduceChannel
response, err := SendMessageResponse(channel, ctx, event, payload, headers, timeout)
// Возвращает: "channel is nil - cannot produce"

// 3. Ошибки событий
response, err := SendMessageResponse(channel, ctx, "unknown_event", payload, headers, timeout)
// Возвращает: "event 'unknown_event' not found in Publishes for this service"

// 4. Ошибки сериализации
type InvalidStruct struct {
    Channel chan int `json:"channel"` // Каналы не сериализуются в JSON
}
response, err := SendMessageResponse(channel, ctx, event, InvalidStruct{}, headers, timeout)
// Возвращает: "marshal payload: json: unsupported type: chan int"

// 5. Ошибки таймаута
response, err := SendMessageResponse(channel, ctx, event, payload, headers, 1*time.Second)
// Возвращает: "timeout waiting for response to api_role_create"
```

#### 5.6 Стратегии обработки

```go
func handleMessage(ctx ibroker.ConsumeContext, payload MyPayload, headers map[string]string) {
    // 1. Валидация входных данных
    if err := validatePayload(payload); err != nil {
        log.Printf("Validation error: %v", err)
        ctx.Reject() // Отклонить без возврата
        return
    }

    // 2. Бизнес-логика с retry
    if err := processBusinessLogic(payload); err != nil {
        log.Printf("Business logic error: %v", err)
        ctx.Nack() // Отправить в retry
        return
    }

    // 3. Успешная обработка
    ctx.Ack() // Подтвердить
}

func validatePayload(payload MyPayload) error {
    if payload.Role == "" {
        return fmt.Errorf("role is required")
    }
    return nil
}
```

#### 5.7 Безопасная обработка nil

```go
// Nil клиент
var client *RabbitMQClient
err := client.Close() // Возвращает nil, не паникует

// Nil соединение
client := &RabbitMQClient{Conn: nil}
err := client.Close() // Возвращает nil, не паникует

// Nil канал
var channel IBrokerClientProduceChannel
err := channel.Close() // Возвращает nil, не паникует
```

---

## 6. API функций

### 🔧 Основные интерфейсы

#### 6.1 IBrokerClient

```go
type IBrokerClient interface {
    NewConsumeChannel(eventType EBrokerEventType) (IBrokerClientConsumeChannel, error)
    NewProduceChannel(eventType EBrokerEventType) (IBrokerClientProduceChannel, error)
    Close(ctx context.Context, timeout time.Duration) error
}
```

**Методы:**
- `NewConsumeChannel(eventType)` — создает канал для потребления сообщений определенного типа события
- `NewProduceChannel(eventType)` — создает канал для публикации сообщений определенного типа события
- `Close(ctx, timeout)` — корректно закрывает клиент с ожиданием завершения активных задач

#### 6.2 ConsumeContext (для fire-and-forget)

```go
type ConsumeContext interface {
    Ack()      // Подтвердить обработку сообщения
    Nack()     // Отклонить с возвратом в retry очередь
    Reject()   // Отклонить и отправить в dead letter queue
    context.Context
}
```

**Методы:**
- `Ack()` — подтверждает успешную обработку, сообщение удаляется из очереди
- `Nack()` — отклоняет сообщение и отправляет в retry очередь (до достижения max_retries, затем в DLQ)
- `Reject()` — отклоняет сообщение и немедленно отправляет в dead letter queue

#### 6.3 ConsumeContextResponse (для RPC с ответом)

```go
type ConsumeContextResponse interface {
    Ack(response any) // Подтвердить с кастомным ответом
    Nack()            // Отклонить с возвратом в retry очередь
    Reject()          // Отклонить и отправить в dead letter queue
    context.Context
}
```

**Методы:**
- `Ack(response any)` — подтверждает успешную обработку и отправляет кастомный ответ обратно отправителю. Параметр `response` сериализуется в JSON и отправляется в reply-очередь
- `Nack()` — отклоняет сообщение и отправляет в retry очередь. После достижения max_retries отправляет ошибку в reply-очередь и сообщение в DLQ
- `Reject()` — отклоняет сообщение, отправляет структурированную ошибку в reply-очередь и сообщение в dead letter queue

#### 📊 Сравнение ConsumeContext vs ConsumeContextResponse

| Характеристика | ConsumeContext | ConsumeContextResponse |
|----------------|----------------|------------------------|
| **Назначение** | Fire-and-forget сообщения | RPC-запросы с ответом |
| **Метод Ack** | `Ack()` без параметров | `Ack(response any)` с кастомным ответом |
| **Отправка ответа** | ❌ Не отправляет | ✅ Отправляет в reply-очередь |
| **Используется в** | `ConsumeMessage[T]()` | `ConsumeMessageResponse[T]()` |
| **Парный Publisher** | `SendMessage()` | `SendMessageResponse()` |
| **Поля в сообщении** | Без CorrelationId и ReplyTo | С CorrelationId и ReplyTo |

**Когда использовать ConsumeContext (fire-and-forget):**
- ✅ Асинхронные уведомления (например, логирование событий)
- ✅ Обработка событий без необходимости ответа
- ✅ Pub/Sub паттерн
- ✅ Когда отправитель не ожидает результата

**Когда использовать ConsumeContextResponse (RPC):**
- ✅ Request-Reply запросы (CRUD операции) с блокирующим ожиданием ответа
- ✅ Когда отправитель ожидает результат
- ✅ Request-Response паттерн поверх message queue
- ✅ Internal API -> Service коммуникация

**Пример различий в коде:**

```go
// Fire-and-forget с ConsumeContext
broker_rmq.ConsumeMessage[MyPayload](
    channel, ctx,
    func(ctx ibroker.ConsumeContext, payload MyPayload, headers map[string]string) {
        processEvent(payload)
        ctx.Ack() // Просто подтверждаем
    },
)

// RPC с ConsumeContextResponse
broker_rmq.ConsumeMessageResponse[MyRequest](
    channel, ctx,
    func(ctx ibroker.ConsumeContextResponse, request MyRequest, headers map[string]string) {
        result := processRequest(request)
        ctx.Ack(result) // Подтверждаем И отправляем ответ
    },
)
```

### 📤 Функции публикации

#### 6.4 SendMessageResponse (RPC с ожиданием ответа)

```go
func SendMessageResponse[PayloadType any, PayloadTypeOut any](
    channel IBrokerClientProduceChannel,
    ctx context.Context,
    payload PayloadType,
    headers map[string]string,
    timeout time.Duration,
) (*PayloadTypeOut, error)
```

**Параметры:**
- `channel` — канал для публикации (IBrokerClientProduceChannel)
- `ctx` — контекст для будущего логгера
- `payload` — данные запроса (типизированный через generics)
- `headers` — дополнительные заголовки (map[string]string)
- `timeout` — максимальное время ожидания ответа

**Возвращает:**
- `*PayloadTypeOut` — указатель на десериализованный ответ
- `error` — ошибка выполнения

**Как работает:**
1. Проверяет, что событие разрешено для публикации для данного сервиса
2. Получает конфигурацию очереди из event_type канала
3. Создает уникальный correlation_id (UUID) для сопоставления запроса и ответа
4. Публикует сообщение в exchange с routing_key из конфигурации
5. Подписывается на reply-очередь и ждет ответ с соответствующим correlation_id
6. Возвращает десериализованный ответ или ошибку при таймауте

#### 6.5 SendMessage (fire-and-forget без ожидания ответа)

```go
func SendMessage[PayloadType any](
    channel IBrokerClientProduceChannel,
    ctx context.Context,
    payload PayloadType,
    headers map[string]string,
) error
```

**Параметры:**
- `channel` — канал для публикации (IBrokerClientProduceChannel)
- `ctx` — контекст для будущего логгера
- `payload` — данные сообщения (типизированный)
- `headers` — дополнительные заголовки (map[string]string)

**Возвращает:**
- `error` — ошибка выполнения

**Отличия от SendMessageResponse:**
- Не устанавливает correlation_id и reply_to
- Не ожидает ответа
- Используется для асинхронных уведомлений

### 📥 Функции потребления

#### ⚠️ ВАЖНО: Постоянная подписка на очереди
- `ConsumeMessageResponse` и `ConsumeMessage` запускают **постоянную подписку** на очередь
- Функция запускает горутину, которая непрерывно читает сообщения из очереди
- НЕ получение одного конкретного сообщения — обработка будет продолжаться до закрытия канала
- Для остановки потребления используйте `client.Close(ctx, timeout)` — это обеспечит graceful shutdown

#### ⚠️ ВАЖНО: Управление жизненным циклом канала
- **Канал закрывается автоматически** при вызове `client.Close(ctx, timeout)`
- При `client.Close()` закрывается соединение с RabbitMQ, что автоматически закрывает все каналы (стандартное поведение AMQP)
- Ручное закрытие канала через `channel.Close()` допустимо, но не рекомендуется
- **Рекомендуемый подход**: использовать `client.Close()` для graceful shutdown:
  ```go
  // После запуска всех consumer'ов
  defer func() {
      if err := client.Close(context.Background(), 10*time.Second); err != nil {
          log.Printf("Shutdown error: %v", err)
      }
  }()
  ```
- При `client.Close()` все каналы закрываются автоматически через закрытие соединения, все горутины корректно завершаются

#### 6.6 ConsumeMessageResponse (RPC с отправкой ответа)

```go
func ConsumeMessageResponse[PayloadType any](
    channel IBrokerClientConsumeChannel,
    ctx context.Context,
    handler ConsumeHandlerResponse[PayloadType],
) error

// где ConsumeHandlerResponse определен как:
type ConsumeHandlerResponse[PayloadType any] func(
    context ConsumeContextResponse,
    payload PayloadType,
    headers map[string]string
)
```

**Параметры:**
- `channel` — канал для потребления (IBrokerClientConsumeChannel)
- `ctx` — контекст для будущего логгера
- `handler` — функция-обработчик RPC-запросов с возможностью отправки ответа

**Возвращает:**
- `error` — ошибка подписки

**Как работает:**
1. Проверяет, что событие разрешено для подписки для данного сервиса
2. Получает конфигурацию очереди и prefetch из event_type канала
3. Подписывается на очередь с настройками Qos — **запускается постоянная подписка**
4. Запускает горутину для **непрерывной обработки** сообщений с ограничением параллельности (semaphore)
5. Для каждого сообщения создает ConsumeContextResponse с методами Ack(response), Nack(), Reject()
6. **Обработка продолжается бесконечно** до закрытия канала через `client.Close()`
7. При shutdown:
   - Отменяется контекст (горутины получают сигнал через `<-client.ShutdownContext().Done()`)
   - **Активные обработчики завершают работу** (ждет через WaitGroup)
   - Закрывается соединение, что автоматически закрывает все каналы

#### 6.7 ConsumeMessage (fire-and-forget без ответа)

```go
func ConsumeMessage[PayloadType any](
    channel IBrokerClientConsumeChannel,
    ctx context.Context,
    handler ConsumeHandler[PayloadType],
) error

// где ConsumeHandler определен как:
type ConsumeHandler[PayloadType any] func(
    context ConsumeContext,
    payload PayloadType,
    headers map[string]string
)
```

**Параметры:**
- `channel` — канал для потребления (IBrokerClientConsumeChannel)
- `ctx` — контекст для будущего логгера
- `handler` — функция-обработчик без отправки ответа

**Возвращает:**
- `error` — ошибка подписки

**Как работает:**
1. Проверяет, что событие разрешено для подписки для данного сервиса
2. Получает конфигурацию очереди и prefetch из event_type канала
3. Подписывается на очередь с настройками Qos — **запускается постоянная подписка**
4. Запускает горутину для **непрерывной обработки** сообщений с ограничением параллельности (semaphore)
5. Для каждого сообщения создает ConsumeContext с методами Ack(), Nack(), Reject()
6. **Обработка продолжается бесконечно** до закрытия канала через `client.Close()`
7. При shutdown:
   - Отменяется контекст (горутины получают сигнал через `<-client.ShutdownContext().Done()`)
   - **Активные обработчики завершают работу** (ждет через WaitGroup)
   - Закрывается соединение, что автоматически закрывает все каналы

**Отличия от ConsumeMessageResponse:**
- Не отправляет ответы в reply-очередь
- Метод Ack() не принимает параметров
- Используется для обработки асинхронных уведомлений

### 🛑 Функции управления жизненным циклом

#### 6.8 Закрытие клиента (graceful shutdown)

```go
// Рекомендуемый способ
if err := client.Close(ctx, 10*time.Second); err != nil { /* handle */ }
```

**Параметры:**
- `ctx` — контекст для уведомления активных операций
- `timeout` — максимальное время ожидания завершения активных задач

**Как работает:**
1. Устанавливает флаг `shuttingDown` через `atomic.Bool` (блокируются новые задачи и каналы)
2. Отменяет внутренний `shutdownCtx`, чтобы остановить consumer горутины
3. Ждет завершения `sync.WaitGroup` или истечения `timeout`
4. Закрывает соединение с RabbitMQ

**Пример использования:**

```go
client, _ := broker_rmq.NewRabbitMQClient("AuthzService", "amqp://guest:guest@localhost:5672/")
defer func() {
    if err := client.Close(context.Background(), 10*time.Second); err != nil {
        log.Printf("Shutdown error: %v", err)
    }
}()

// С обработкой сигналов
sigChan := make(chan os.Signal, 1)
signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

<-sigChan
fmt.Println("Shutdown signal received")

ctx := context.Background()

if err := client.Close(ctx, 10*time.Second); err != nil {
    log.Printf("Shutdown error: %v", err)
}
```

**Внутренние методы (доступны на уровне RabbitMQClient):**

```go
// Shutdown — низкоуровневый метод, используется внутри Close
func (client *RabbitMQClient) Shutdown(ctx context.Context) error

// AddTask — отмечает начало асинхронной операции
func (client *RabbitMQClient) AddTask()

// DoneTask — отмечает завершение асинхронной операции
func (client *RabbitMQClient) DoneTask()

// IsShuttingDown — проверяет, идет ли процесс shutdown
func (client *RabbitMQClient) IsShuttingDown() bool
```

**⚠️ ВАЖНО: Управление каналами при закрытии:**
- **Каналы закрываются автоматически** при вызове `client.Close(ctx, timeout)`
- При закрытии соединения с RabbitMQ все каналы закрываются автоматически (поведение AMQP)
- НЕ нужно явно вызывать `channel.Close()` — это сделает graceful shutdown автоматически
- При вызове `client.Close()` закрывается соединение, что автоматически закрывает ВСЕ каналы (и consume, и produce)
- Каналы закрываются только после завершения всех активных обработчиков (через WaitGroup)
- Ручное закрытие канала возможно, но может привести к преждевременному завершению обработчиков

**Защита от гонки данных:**
- Новые каналы не создаются при `IsShuttingDown() == true`
- Новые задачи игнорируются в `AddTask()` при shutdown
- RPC-запросы проверяют shutdown перед созданием reply-каналов
- Consumer горутины останавливают прием новых сообщений при отмене `shutdownCtx`
- `sync.Once` гарантирует однократное выполнение shutdown
- `atomic.Bool` обеспечивает атомарные операции с флагом shutdown

### 🏷️ Типы событий

```go
const (
    // API Authz Roles Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzRolesCreate EBrokerEventType = "api_authz_roles_create"
	BrokerEventApiAuthzRolesRead   EBrokerEventType = "api_authz_roles_read"
	BrokerEventApiAuthzRolesUpdate EBrokerEventType = "api_authz_roles_update"
	BrokerEventApiAuthzRolesDelete EBrokerEventType = "api_authz_roles_delete"

    // API Authz Users Rejection Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzUsersRejectionCreate EBrokerEventType = "api_authz_users_rejection_create"
	BrokerEventApiAuthzUsersRejectionRead   EBrokerEventType = "api_authz_users_rejection_read"
	BrokerEventApiAuthzUsersRejectionDelete EBrokerEventType = "api_authz_users_rejection_delete"

    // API Authz Roles Permissions Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzRolesPermissionsRead   EBrokerEventType = "api_authz_roles_permissions_read"
	BrokerEventApiAuthzRolesPermissionsUpdate EBrokerEventType = "api_authz_roles_permissions_update"

    // API Authz System Functions Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzSystemFunctionsRead EBrokerEventType = "api_authz_system_functions_read"

    // API Authz Users By ID Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzUsersByIdDelete EBrokerEventType = "api_authz_users_by_id_delete"
	BrokerEventApiAuthzUsersByIdCreate EBrokerEventType = "api_authz_users_by_id_create"

    // API Authz Roles Info Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzRolesInfoRead  EBrokerEventType = "api_authz_roles_info_read"
	BrokerEventApiAuthzRolesChildRead EBrokerEventType = "api_authz_roles_child_read"
	BrokerEventApiAuthzRolesUsersRead EBrokerEventType = "api_authz_roles_users_read"

    // API Authz Users Roles Events (публикует InternalApi, подписывается AuthzService)
	BrokerEventApiAuthzUsersRolesRead EBrokerEventType = "api_authz_users_roles_read"

    // API Authn Users Events (публикует InternalApi, подписывается AuthnService)
	BrokerEventApiAuthnUsersCreate EBrokerEventType = "api_authn_users_create"
	BrokerEventApiAuthnUsersRead   EBrokerEventType = "api_authn_users_read"
	BrokerEventApiAuthnUsersUpdate EBrokerEventType = "api_authn_users_update"
	BrokerEventApiAuthnUsersDelete EBrokerEventType = "api_authn_users_delete"
	BrokerEventApiAuthnUsersLogout EBrokerEventType = "api_authn_users_logout"

    // API Authn Users Selected Events (публикует InternalApi, подписывается AuthnService)
	BrokerEventApiAuthnUsersSelectedRead EBrokerEventType = "api_authn_users_selected_read"
	BrokerEventApiAuthnUser              EBrokerEventType = "api_authn_user"

    // Authn -> Authz Session Events (публикует AuthnService, подписывается AuthzService)
	BrokerEventAuthnAuthzSessionCreated  EBrokerEventType = "authn_authz_session_created"
	BrokerEventAuthnAuthzSessionCanceled EBrokerEventType = "authn_authz_session_canceled"

    // Authz -> Authn Session Events (публикует AuthzService, подписывается AuthnService)
	BrokerEventAuthzAuthnSessionRead EBrokerEventType = "authz_authn_session_read"

    // Authz -> Authn Users Events
	BrokerEventAuthzAuthnAllUsersRead      EBrokerEventType = "authz_authn_all_users_read"
	BrokerEventAuthzAuthnSelectedUsersRead EBrokerEventType = "authz_authn_selected_users_read"
)
```

**Поток событий:**
- **InternalApi** публикует Request-Reply запросы управления ролями, пользователями, отказами пользователей и специфичными операциями с пользователями
- **AuthzService** обрабатывает Request-Reply запросы управления ролями и отказами пользователей, а также подписывается на события создания/обновления/удаления пользователей и сессий от AuthnService
- **AuthnService** публикует события о пользователях и сессиях, и обрабатывает Request-Reply запросы управления пользователями и специфичными операциями от Internal API
- **AuthnService** и **AuthzService** обмениваются событиями сессий (`authn_authz_session_created`, `authn_authz_session_canceled`, `authz_authn_session_read`, `authz_authn_all_users_read`, `authz_authn_selected_users_read`)

### 🏢 Типы сервисов

```go
const (
    BrokerAuthzService      EBrokerServices = "AuthzService"
    BrokerAuthnService      EBrokerServices = "AuthnService"
    BrokerInternalApiService EBrokerServices = "InternalApi"
)
```

**Роли сервисов:**
- **AuthzService** — обрабатывает (Request-Reply consumer) запросы управления ролями и отказами пользователей, а также подписывается на события пользователей и сессий от AuthnService
- **AuthnService** — публикует события о пользователях и сессиях, обрабатывает Request-Reply запросы (producer и consumer) управления пользователями и специфичными операциями, и подписывается на события сессий от AuthzService
- **InternalApi** — только публикует (Request-Reply producer) запросы на управление ролями, пользователями, отказами пользователей и специфичными операциями

---

## 7. Структура данных

### 📊 Модели конфигурации

#### 7.1 Config

```go
type Config struct {
    Title      string                  `json:"title"`
    Version    string                  `json:"version"`
    Format     string                  `json:"format"`
    Exchanges  map[string]ExchangeSpec `json:"exchanges"`
    Queues     map[string]QueueSpec    `json:"queues"`
    EventTypes map[string]EventType    `json:"event_types"`
    Services   map[string]ServiceSpec  `json:"services"`
}
```

#### 7.2 ExchangeSpec

```go
type ExchangeSpec struct {
    Type        string `json:"type"`        // direct, topic, fanout, headers
    Description string `json:"description"` // Описание назначения
}
```

#### 7.3 QueueSpec

```go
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
```

#### 7.4 EventType

```go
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
```

#### 7.5 ServiceSpec

```go
type ServiceSpec struct {
    Publishes  []string `json:"publishes"`  // Публикуемые события
    Subscribes []string `json:"subscribes"` // Подписываемые события
}
```

### 🔧 Модели сервисов

#### 7.6 RabbitMQClient

```go
type RabbitMQClient struct {
    Conn            domain.IAMQPConnection
    Models          *models.Config
    EventsPublish   map[string]models.EventType
    EventsSubscribe map[string]models.EventType

    // Поля для graceful shutdown
    wg             sync.WaitGroup     // отслеживает активные горутины и задачи
    shutdownOnce   sync.Once          // гарантирует, что shutdown выполняется только один раз
    shutdownCtx    context.Context    // контекст для уведомления о начале завершения
    shutdownCancel context.CancelFunc // функция отмены контекста завершения
    shuttingDown   atomic.Bool        // атомарный флаг состояния завершения работы
}
```

**Поля Graceful Shutdown:**
- `wg` — отслеживает количество активных задач (consumer горутины, RPC-запросы)
- `shutdownOnce` — предотвращает множественные вызовы shutdown через `sync.Once`
- `shutdownCtx` — контекст, который отменяется при старте shutdown
- `shutdownCancel` — функция для отмены `shutdownCtx`
- `shuttingDown` — атомарный флаг, предотвращающий прием новых задач

#### 7.7 RabbitMQConsumeChannel

```go
type RabbitMQConsumeChannel struct {
    Ch         domain.IAMQPChannel
    ClientData *RabbitMQClient
    EventType  ibroker_interface.EBrokerEventType
}
```

#### 7.8 RabbitMQProduceChannel

```go
type RabbitMQProduceChannel struct {
    Ch                     domain.IAMQPChannel
    ReplyCh                domain.IAMQPChannel
    ClientData             *RabbitMQClient
    EventType              ibroker_interface.EBrokerEventType
    AnsweringChannelsMap   map[string]chan any
    AnsweringChannelsMutex sync.RWMutex
}
```

#### 7.9 RabbitMQConsumeContext

```go
type RabbitMQConsumeContext struct {
    context.Context
    Ch         domain.IAMQPChannel
    Delivery   domain.IAMQPDelivery
    EventSpec  models.EventType
    ClientData *RabbitMQClient
}
```

### 📝 Примеры структур данных

#### 7.10 Пример запроса

```go
type CreateRoleRequest struct {
    RoleID     string   `json:"role_id"`
    Type       string   `json:"type"`       // RBAC, ABAC
    Action     string   `json:"action"`     // read, write, delete
    Resource   string   `json:"resource"`   // camera, user, etc.
    Role       string   `json:"role"`       // admin, user, viewer
    Permissions []string `json:"permissions,omitempty"`
}
```

#### 7.11 Пример ответа

```go
type CreateRoleResponse struct {
    Status  string `json:"status"`  // success, error
    RoleID  string `json:"role_id"`
    Message string `json:"message,omitempty"`
    Error   string `json:"error,omitempty"`
}
```

---

## 8. Описание кода

### 🏗️ Архитектурные паттерны

#### 8.1 Dependency Injection
Библиотека использует внедрение зависимостей через интерфейсы:

```go
// Интерфейс позволяет легко тестировать и заменять реализации
type IBrokerClient interface {
    NewConsumeChannel(eventType EBrokerEventType) (IBrokerClientConsumeChannel, error)
    NewProduceChannel(eventType EBrokerEventType) (IBrokerClientProduceChannel, error)
    Close(ctx context.Context, timeout time.Duration) error
}

// Конкретная реализация
type RabbitMQClient struct {
    Conn   domain.IAMQPConnection
    Models *models.Config
    // ...
}
```

#### 8.2 Factory Pattern
Создание клиентов через фабричную функцию:

```go
func NewRabbitMQClient(service string, url string) (ibroker_interface.IBrokerClient, error) {
    // 1. Загрузка конфигурации
    model, err := config.LoadConfig("./broker_client/rabbitmq_queue_config.json")

    // 2. Проверка существования сервиса
    if _, exists := model.Services[service]; !exists {
        return nil, fmt.Errorf("service '%s' not found", service)
    }

    // 3. Создание соединения
    conn, err := domain.NewAMQPConnectionDial(url)

    // 4. Инициализация клиента
    client := &broker_service.RabbitMQClient{
        Conn:   conn,
        Models: model,
        // ...
    }

    // 5. Настройка событий и ресурсов
    client.PopulateServiceEvents(service)
    client.InitializeServiceExchanges(model.Exchanges)
    client.InitializeServiceQueues(model.Queues)

    return client, nil
}
```

#### 8.3 Strategy Pattern
Обработка сообщений через стратегии:

```go
// Разные стратегии обработки в зависимости от результата
func (ctx *RabbitMQConsumeContext) Ack() {
    // Стратегия успешной обработки
    sendReply(ctx.ClientData, ctx.Ch, *ctx.EventSpec.ReplyToQueue,
              ctx.Delivery.CorrelationId, "ok", "processed")
    ctx.Delivery.Ack(false)
}

func (ctx *RabbitMQConsumeContext) Nack() {
    // Стратегия повторной обработки
    retry_count := getRetryCount(ctx.Delivery.Headers)
    if retry_count < *ctx.EventSpec.MaxRetries {
        moveToRetry(ctx.ClientData, ctx.Ch, ctx.EventSpec, &ctx.Delivery, retry_count+1)
    } else {
        moveToDeadLetter(ctx.ClientData, ctx.Ch, ctx.EventSpec, &ctx.Delivery)
    }
    ctx.Delivery.Ack(false)
}
```

### 🔄 Поток выполнения

#### 8.4 Инициализация клиента

```go
// 1. Загрузка конфигурации
model, err := config.LoadConfig("./broker_client/rabbitmq_queue_config.json")

// 2. Создание соединения с RabbitMQ
conn, err := domain.NewAMQPConnectionDial(url)

// 3. Создание клиента
client := &RabbitMQClient{
    Conn:            conn,
    Models:          model,
    EventsPublish:   make(map[string]models.EventType),
    EventsSubscribe: make(map[string]models.EventType),
}

// 4. Заполнение событий для сервиса
client.PopulateServiceEvents(service)

// 5. Инициализация exchanges
client.InitializeServiceExchanges(model.Exchanges)

// 6. Инициализация queues
client.InitializeServiceQueues(model.Queues)
```

#### 8.5 Отправка RPC-запроса

```go
// 1. Проверка разрешений
event_spec, ok := client.EventsPublish[string(event_type)]
if !ok {
    return nil, fmt.Errorf("event '%s' not found in Publishes", event_type)
}

// 2. Получение конфигурации очереди
queue_spec, ok := client.Models.Queues[event_spec.Queue]

// 3. Сериализация payload
body, err := json.Marshal(payload)

// 4. Генерация correlation_id
correlation_id := uuid.New().String()

// 5. Публикация сообщения
err := amqp_ch.PublishWithContext(
    time_ctx,
    queue_spec.Exchange,
    queue_spec.RoutingKey,
    true, // mandatory
    false,
    amqp.Publishing{
        ContentType:   "application/json",
        CorrelationId: correlation_id,
        ReplyTo:       *event_spec.ReplyToQueue,
        Body:          body,
        Headers:       msg_headers,
    },
)

// 6. Ожидание ответа
for {
    select {
    case <-time_ctx.Done():
        return nil, fmt.Errorf("timeout waiting for response")
    case msg, ok := <-msgs:
        if msg.CorrelationId == correlation_id {
            return msg.Body, nil
        }
    }
}
```

#### 8.6 Обработка сообщений

```go
// 1. Подписка на очередь
msgs, err := amqp_ch.Consume(queue_name, "", false, false, false, false, nil)

// 2. Запуск горутины обработки
go func() {
    for msg := range msgs {
        semaphore <- struct{}{} // Ограничение concurrency

        go func(delivery domain.IAMQPDelivery) {
            defer func() { <-semaphore }()

            // 3. Создание контекста
            consume_ctx := &RabbitMQConsumeContext{
                Context:    ctx,
                Ch:         amqp_ch,
                Delivery:   msg,
                EventSpec:  event_spec,
                ClientData: client,
            }

            // 4. Декодирование payload
            var payload PayloadType
            json.Unmarshal(msg.Body(), &payload)

            // 5. Вызов обработчика
            handler(consume_ctx, payload, headers)
        }(msg)
    }
}()
```

### 🛡️ Обработка ошибок и Graceful Shutdown

#### 8.7 Graceful Shutdown Implementation

**Файлы:**
- `internal/rabbitmq/broker_service/graceful_shutdown.go` — реализация shutdown логики

Библиотека использует комбинацию `sync.WaitGroup`, `atomic.Bool` и `context.Context` для корректного завершения работы:

```go
type RabbitMQClient struct {
    Conn            domain.IAMQPConnection
    Models          *models.Config
    EventsPublish   map[string]models.EventType
    EventsSubscribe map[string]models.EventType

    // Поля для graceful shutdown
    wg             sync.WaitGroup     // отслеживает активные горутины и задачи
    shutdownOnce   sync.Once          // гарантирует, что shutdown выполняется только один раз
    shutdownCtx    context.Context    // контекст для уведомления о начале завершения
    shutdownCancel context.CancelFunc // функция отмены контекста завершения
    shuttingDown   atomic.Bool        // атомарный флаг состояния завершения работы
}

// Shutdown запускает процесс корректного завершения работы
func (client *RabbitMQClient) Shutdown(ctx context.Context) error {
    var shutdown_err error

    client.shutdownOnce.Do(func() {
        // 1. Устанавливаем флаг завершения (блокирует новые задачи)
        client.shuttingDown.Store(true)

        // 2. Отменяем контекст (уведомляем горутины)
        if client.shutdownCancel != nil {
            client.shutdownCancel()
        }

        // 3. Ждем завершения активных задач
        done := make(chan struct{})
        go func() {
            client.wg.Wait()
            close(done)
        }()

        // 4. Конкурентное ожидание (либо завершение, либо таймаут)
        select {
        case <-done:
            fmt.Println("[graceful] Все задачи завершены")
        case <-ctx.Done():
            shutdown_err = fmt.Errorf("graceful shutdown timed out: %w", ctx.Err())
        }

        // 5. Принудительно закрываем соединение
        if close_err := client.Close(); close_err != nil {
            shutdown_err = errorsJoin(shutdown_err, close_err)
        }
    })

    return shutdown_err
}

// AddTask отмечает начало асинхронной операции
func (client *RabbitMQClient) AddTask() {
    if client.IsShuttingDown() {
        return // Не принимаем новые задачи при shutdown
    }
    client.wg.Add(1)
}

// DoneTask отмечает завершение асинхронной операции
func (client *RabbitMQClient) DoneTask() {
    client.wg.Done()
}

// IsShuttingDown проверяет состояние shutdown
func (client *RabbitMQClient) IsShuttingDown() bool {
    return client.shuttingDown.Load()
}
```

**Использование Graceful Shutdown:**

```go
import (
    "context"
    "os"
    "os/signal"
    "syscall"
    "time"

    broker_rmq "broker_client/pkg/rabbitmq"
)

func main() {
    client, _ := broker_rmq.NewRabbitMQClient("AuthzService", "amqp://guest:guest@localhost:5672/")

    // Настройка обработки сигналов
    sigChan := make(chan os.Signal, 1)
    signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

    // ... работа с клиентом ...

    // Ожидание сигнала
    <-sigChan
    fmt.Println("Shutdown signal received")

    // Graceful shutdown
    ctx := context.Background()
    if err := client.Close(ctx, 10*time.Second); err != nil {
        log.Printf("Shutdown error: %v", err)
    }
}
```

**Защита от гонки данных:**
- При shutdown новые каналы не создаются (`IsShuttingDown()` проверка)
- Новые задачи не принимаются (`AddTask()` игнорирует при shutdown)
- RPC-запросы проверяют shutdown перед созданием reply-каналов
- Consumer горутины останавливают прием новых сообщений при отмене `shutdownCtx`

#### 8.8 Безопасная обработка nil и ошибок

```go
// Безопасная обработка nil клиента
func (client *RabbitMQClient) Close() error {
    if client == nil {
        return nil // Не паникуем на nil
    }
    if client.Conn != nil {
        return client.Conn.Close()
    }
    return nil
}

// Валидация входных данных
func validateEventType(eventType EBrokerEventType, events map[string]models.EventType) error {
    if _, exists := events[string(eventType)]; !exists {
        return fmt.Errorf("event '%s' not found in configuration", eventType)
    }
    return nil
}

// Retry логика с фиксированной задержкой (TTL очереди)
func moveToRetry(client *RabbitMQClient, ch domain.IAMQPChannel, event_spec models.EventType,
                 msg domain.IAMQPDelivery, retry_count int) error {
    // Retry-очередь имеет TTL (по умолчанию 5000ms), после истечения которого
    // сообщение автоматически возвращается в основную очередь

    headers := msg.Headers()
    if headers == nil {
        headers = amqp.Table{}
    }
    headers["x-retry-count"] = retry_count
    headers["x-retry-timestamp"] = time.Now().Unix()

    // Публикация в retry-очередь
    return ch.Publish(
        retry_queue_spec.Exchange,
        retry_queue_spec.RoutingKey,
        false, false,
        amqp.Publishing{
            Headers:       headers,
            ContentType:   msg.ContentType(),
            CorrelationId: msg.CorrelationId(),
            ReplyTo:       msg.ReplyTo(),
            Body:          msg.Body(),
        },
    )
}

// Move to DLQ с метаданными для анализа
func MoveToDeadLetter(client *RabbitMQClient, ch domain.IAMQPChannel, event_spec models.EventType,
                       msg domain.IAMQPDelivery) error {
    headers := msg.Headers()
    if headers == nil {
        headers = amqp.Table{}
    }

    // Добавляем метаданные для анализа
    retry_count := getRetryCount(msg.Headers())
    headers["x-dlq-timestamp"] = time.Now().Unix()
    headers["x-dlq-reason"] = "max_retries_exceeded"
    headers["x-original-queue"] = event_spec.Queue
    headers["x-retry-count"] = retry_count
    headers["x-max-retries"] = *event_spec.MaxRetries

    // DLQ имеет TTL 7 дней (604800000ms)
    return ch.Publish(...)
}
```

---

## 9. Инструкции по сборке и использованию

### 🛠️ Требования

#### 9.1 Системные требования
- **Go 1.21+** — [установка Go](https://golang.org/doc/install)
- **RabbitMQ 3.10-management** — [установка RabbitMQ](https://www.rabbitmq.com/download.html)
- **Git** — для клонирования репозитория

#### 9.2 Зависимости
```go
require (
    github.com/google/uuid v1.6.0
    github.com/rabbitmq/amqp091-go v1.10.0
)
```

### 📦 Установка

#### 9.3 Клонирование репозитория

```bash
git clone <repository-url>
cd super_repo/broker_client
```

#### 9.4 Установка зависимостей

```bash
go mod tidy
```

#### 9.5 Сборка

```bash
# Сборка библиотеки
go build ./...
```

### 🐳 Docker

#### 9.6 Запуск RabbitMQ через Docker

```bash
# Запуск RabbitMQ
docker run -d --name rabbitmq \
  -p 5672:5672 \
  -p 15672:15672 \
  -e RABBITMQ_DEFAULT_USER=guest \
  -e RABBITMQ_DEFAULT_PASS=guest \
  rabbitmq:3.10-management

# Проверка статуса
docker ps | grep rabbitmq
```

#### 9.7 Запуск RabbitMQ через Docker Compose (в приоритете)

```yaml
# docker-compose.yml
services:
  rabbitmq:
    hostname: broker_rabbitmq
    image: rabbitmq:3.10-management
    environment:
      - RABBITMQ_DEFAULT_USER=guest
      - RABBITMQ_DEFAULT_PASS=guest
      - RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit log_levels [{connection,error},{default,error}] -rabbit disk_free_limit 2147483648
    volumes:
      - ./broker_client/rabbitmq_broker_data:/var/lib/rabbitmq
    command: >
      bash -c "rabbitmq-plugins enable --offline rabbitmq_stream rabbitmq_management &&
              rabbitmq-server"
    ports:
      - 15672:15672
      - 5672:5672

volumes:
  rabbitmq_brocker_data:

```

```bash
# Запуск
docker-compose up -d

# Остановка
docker-compose down
```

### ⚙️ Конфигурация (для разработчиков брокера)

#### 9.8 Настройка RabbitMQ

```bash
# Создание пользователя
rabbitmqctl add_user myuser mypassword

# Создание виртуального хоста
rabbitmqctl add_vhost myvhost

# Назначение прав
rabbitmqctl set_permissions -p myvhost myuser ".*" ".*" ".*"

# Включение плагинов
rabbitmq-plugins enable rabbitmq_management
rabbitmq-plugins enable rabbitmq_stream
```

#### 9.9 Настройка конфигурации

```json
{
  "title": "My Service Configuration",
  "version": "1.0.0",
  "exchanges": {
    "my.exchange": {
      "type": "direct",
      "description": "My service exchange"
    }
  },
  "queues": {
    "my.queue": {
      "exchange": "my.exchange",
      "routing_key": "my.routing.key",
      "durable": true,
      "x-dead-letter-exchange": "my.exchange.retry"
    }
  },
  "event_types": {
    "my_event": {
      "queue": "my.queue",
      "reply_to_queue": "my.responses.queue",
      "dead_to_queue": "my.queue.dead",
      "retry_to_queue": "my.queue.retry",
      "max_retries": 3
    }
  },
  "services": {
    "MyService": {
      "publishes": ["my_event"],
      "subscribes": []
    }
  }
}
```

### 🚀 Использование

#### 9.10 Базовое использование

```go
package main

import (
    "context"
    "log"
    "time"

    ibroker "broker_client/pkg/ibroker_interface"
    broker_rmq "broker_client/pkg/rabbitmq"
)

func main() {
    // Создание клиента
    client, err := broker_rmq.NewRabbitMQClient("MyService", "amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatal(err)
    }
    // Используйте Close для graceful shutdown
    defer func() {
        if client != nil {
            if err := client.Close(context.Background(), 10*time.Second); err != nil {
                log.Printf("Shutdown error: %v", err)
            }
        }
    }()

    // ⚠️ ВАЖНО: Создавайте отдельные каналы для каждого типа события
    // produceChannel, err := client.NewProduceChannel(ibroker.BrokerEventApiRolesCreate)
    // consumeChannel, err := client.NewConsumeChannel(ibroker.BrokerEventApiRolesCreate)
}
```

#### 9.11 Интеграция в проект

**Вариант 1: Используя go.work (recommended для mono-repo)**

В корне репозитория `super_repo` уже настроен `go.work`:

```go
// go.work
go 1.21

use (
    ./broker_client
    ./test_consumer
    ./test_producer
    // ... другие модули
)
```

В вашем сервисе просто импортируйте:

```go
import (
    ibroker "broker_client/pkg/ibroker_interface"
    broker_rmq "broker_client/pkg/rabbitmq"
)
```

**Вариант 2: Используя replace directive**

В `go.mod` вашего сервиса:

```go
module my-service

go 1.21

require (
    broker_client v0.0.0
)

replace broker_client => ../broker_client
```

**Важно:** Имя модуля — `broker_client`, а не что-то другое!

### 🔧 Разработка

#### 9.12 Запуск тестов

```bash
# Запуск всех тестов
go test ./...

# Запуск тестов с покрытием
go test -cover ./...

# Запуск тестов с детальным выводом
go test -v ./...

# Запуск по скриптам на Windows
super_repo/broker_client> .\scripts\dev\generate_test_coverage.ps1

# Запуск по скриптам на Linux
super_repo/broker_client> ./scripts/dev/generate_test_coverage.sh

# В скриптах для подсчёта количества проходов кода тестами ставить -covermode=count
# Для включаения атомарного обновления счётчиков покрытия, чтобы корректно измерять coverage при параллельных тестах ставить -covermode=atomic
```

---

## 10. Возможные расширения

### 🔮 Планируемые функции

#### 10.1 Мониторинг и метрики

```go
// Интерфейс для метрик
type MetricsCollector interface {
    IncrementCounter(name string, tags map[string]string)
    RecordHistogram(name string, value float64, tags map[string]string)
    RecordGauge(name string, value float64, tags map[string]string)
}

// Интеграция с Prometheus
type PrometheusMetrics struct {
    messageCounter    prometheus.CounterVec
    processingTime    prometheus.HistogramVec
    queueSize         prometheus.GaugeVec
}

func (m *PrometheusMetrics) IncrementCounter(name string, tags map[string]string) {
    m.messageCounter.WithLabelValues(tags["service"], tags["event"]).Inc()
}
```

#### 10.2 Трассировка

```go
// Интеграция с OpenTelemetry
type TracingClient struct {
    tracer trace.Tracer
    client IBrokerClient
}

func (t *TracingClient) SendMessageResponse(ctx context.Context, event EBrokerEventType, payload interface{}) ([]byte, error) {
    span := t.tracer.StartSpan("broker.send_message")
    defer span.End()

    span.SetAttributes(
        attribute.String("event.type", string(event)),
        attribute.String("service.name", "broker_client"),
    )

    return t.client.SendMessageResponse(ctx, event, payload)
}
```

#### 10.3 Кластеризация

```go
// Поддержка кластера RabbitMQ
type ClusterClient struct {
    nodes []string
    current int
    mutex sync.RWMutex
}

func (c *ClusterClient) GetConnection() (*amqp.Connection, error) {
    c.mutex.RLock()
    node := c.nodes[c.current]
    c.mutex.RUnlock()

    conn, err := amqp.Dial(node)
    if err != nil {
        // Переключение на следующий узел
        c.mutex.Lock()
        c.current = (c.current + 1) % len(c.nodes)
        c.mutex.Unlock()
        return c.GetConnection()
    }

    return conn, nil
}
```

#### 10.4 Автоматическое переподключение

```go
// Клиент с автоматическим переподключением
type ReconnectingClient struct {
    url      string
    client   IBrokerClient
    mutex    sync.RWMutex
    notifier chan struct{}
}

func (r *ReconnectingClient) ensureConnection() error {
    r.mutex.Lock()
    defer r.mutex.Unlock()

    if r.client != nil {
        return nil // Соединение уже установлено
    }

    client, err := broker_rmq.NewRabbitMQClient("MyService", r.url)
    if err != nil {
        return err
    }

    r.client = client

    // Запуск мониторинга соединения
    go r.monitorConnection()

    return nil
}

func (r *ReconnectingClient) monitorConnection() {
    ticker := time.NewTicker(5 * time.Second)
    defer ticker.Stop()

    for range ticker.C {
        if !r.isConnected() {
            r.reconnect()
        }
    }
}
```

---

## 11. Мониторинг и логирование

### 📊 Метрики

#### 11.1 Основные метрики

```go
// Метрики для мониторинга
type BrokerMetrics struct {
    // Счетчики
    MessagesSent      prometheus.CounterVec
    MessagesReceived  prometheus.CounterVec
    MessagesProcessed prometheus.CounterVec
    MessagesFailed    prometheus.CounterVec
    MessagesRetried   prometheus.CounterVec
    MessagesDLQ       prometheus.CounterVec

    // Гистограммы
    ProcessingTime    prometheus.HistogramVec
    ResponseTime      prometheus.HistogramVec

    // Гейджи
    QueueSize         prometheus.GaugeVec
    ActiveConnections prometheus.Gauge
    RetryQueueSize    prometheus.GaugeVec
}
```

#### 11.2 Настройка метрик

```go
func NewBrokerMetrics() *BrokerMetrics {
    return &BrokerMetrics{
        MessagesSent: prometheus.NewCounterVec(
            prometheus.CounterOpts{
                Name: "broker_messages_sent_total",
                Help: "Total number of messages sent",
            },
            []string{"service", "event_type", "status"},
        ),
        ProcessingTime: prometheus.NewHistogramVec(
            prometheus.HistogramOpts{
                Name:    "broker_processing_duration_seconds",
                Help:    "Time spent processing messages",
                Buckets: prometheus.DefBuckets,
            },
            []string{"service", "event_type"},
        ),
    }
}
```

### 📝 Логирование

#### 11.3 Структурированное логирование

```go
// Настройка логгера
func setupLogger() *slog.Logger {
    return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
        Level: slog.LevelInfo,
        AddSource: true,
    }))
}

// Использование в клиенте
type LoggingClient struct {
    client IBrokerClient
    logger *slog.Logger
}

func (l *LoggingClient) SendMessageResponse(ctx context.Context, event EBrokerEventType, payload interface{}) ([]byte, error) {
    start := time.Now()

    l.logger.Info("sending message",
        "event_type", event,
        "payload_size", len(fmt.Sprintf("%v", payload)),
    )

    response, err := l.client.SendMessageResponse(ctx, event, payload)

    duration := time.Since(start)

    if err != nil {
        l.logger.Error("message send failed",
            "event_type", event,
            "duration", duration,
            "error", err,
        )
    } else {
        l.logger.Info("message sent successfully",
            "event_type", event,
            "duration", duration,
            "response_size", len(response),
        )
    }

    return response, err
}
```

#### 11.4 Контекстное логирование

```go
// Добавление контекста к логам
func (c *RabbitMQConsumeContext) logWithContext(level slog.Level, msg string, args ...any) {
    args = append(args,
        "correlation_id", c.Delivery.CorrelationId,
        "queue", c.EventSpec.Queue,
        "retry_count", getRetryCount(c.Delivery.Headers),
    )

    c.logger.Log(context.Background(), level, msg, args...)
}
```

### 🔍 Трассировка

#### 11.5 OpenTelemetry интеграция

```go
// Настройка трассировки
func setupTracing() (func(), error) {
    exporter, err := jaeger.New(jaeger.WithCollectorEndpoint())
    if err != nil {
        return nil, err
    }

    tp := trace.NewTracerProvider(
        trace.WithBatcher(exporter),
        trace.WithResource(resource.NewWithAttributes(
            semconv.SchemaURL,
            semconv.ServiceNameKey.String("broker-client"),
        )),
    )

    otel.SetTracerProvider(tp)

    return func() {
        tp.Shutdown(context.Background())
    }, nil
}

// Использование в клиенте
func (c *TracingClient) SendMessageResponse(ctx context.Context, event EBrokerEventType, payload interface{}) ([]byte, error) {
    tracer := otel.Tracer("broker-client")
    ctx, span := tracer.Start(ctx, "broker.send_message")
    defer span.End()

    span.SetAttributes(
        attribute.String("event.type", string(event)),
        attribute.String("service.name", "broker-client"),
    )

    return c.client.SendMessageResponse(ctx, event, payload)
}
```

### 📈 Health Checks

#### 11.6 Проверка здоровья

```go
// Health check интерфейс
type HealthChecker interface {
    CheckHealth(ctx context.Context) error
}

// Реализация для RabbitMQ
type RabbitMQHealthChecker struct {
    client IBrokerClient
}

func (h *RabbitMQHealthChecker) CheckHealth(ctx context.Context) error {
    // Проверка соединения
    produceChannel, err := h.client.NewProduceChannel()
    if err != nil {
        return fmt.Errorf("failed to create produce channel: %w", err)
    }
    defer produceChannel.Close()

    // Проверка доступности очередей
    // ... дополнительная логика проверки

    return nil
}

// HTTP endpoint для health check
func (s *Server) healthCheckHandler(w http.ResponseWriter, r *http.Request) {
    if err := s.healthChecker.CheckHealth(r.Context()); err != nil {
        w.WriteHeader(http.StatusServiceUnavailable)
        json.NewEncoder(w).Encode(map[string]string{
            "status": "unhealthy",
            "error":  err.Error(),
        })
        return
    }

    w.WriteHeader(http.StatusOK)
    json.NewEncoder(w).Encode(map[string]string{
        "status": "healthy",
    })
}
```

---

## 12. Производительность и масштабирование

### ⚡ Оптимизация производительности

#### 12.1 Connection Pooling

```go
// Пул соединений для переиспользования
type ConnectionPool struct {
    connections chan *amqp.Connection
    factory     func() (*amqp.Connection, error)
    maxSize     int
    mutex       sync.RWMutex
}

func NewConnectionPool(maxSize int, factory func() (*amqp.Connection, error)) *ConnectionPool {
    return &ConnectionPool{
        connections: make(chan *amqp.Connection, maxSize),
        factory:     factory,
        maxSize:     maxSize,
    }
}

func (p *ConnectionPool) Get() (*amqp.Connection, error) {
    select {
    case conn := <-p.connections:
        return conn, nil
    default:
        return p.factory()
    }
}

func (p *ConnectionPool) Put(conn *amqp.Connection) {
    select {
    case p.connections <- conn:
    default:
        conn.Close() // Пул переполнен, закрываем соединение
    }
}
```

#### 12.2 Channel Pooling

```go
// Пул каналов для уменьшения накладных расходов
type ChannelPool struct {
    channels chan *amqp.Channel
    conn     *amqp.Connection
    maxSize  int
}

func (p *ChannelPool) Get() (*amqp.Channel, error) {
    select {
    case ch := <-p.channels:
        return ch, nil
    default:
        return p.conn.Channel()
    }
}

func (p *ChannelPool) Put(ch *amqp.Channel) {
    select {
    case p.channels <- ch:
    default:
        ch.Close() // Пул переполнен
    }
}
```

### 📊 Мониторинг производительности

#### 12.3 Метрики производительности

```go
// Метрики для мониторинга производительности
type PerformanceMetrics struct {
    Throughput     prometheus.CounterVec   // Сообщений в секунду
    Latency        prometheus.HistogramVec // Задержка обработки
    QueueDepth     prometheus.GaugeVec    // Глубина очереди
    ErrorRate      prometheus.CounterVec  // Частота ошибок
    ResourceUsage  prometheus.GaugeVec    // Использование ресурсов
}

func (pm *PerformanceMetrics) RecordMessageProcessed(service, eventType string, duration time.Duration) {
    pm.Throughput.WithLabelValues(service, eventType).Inc()
    pm.Latency.WithLabelValues(service, eventType).Observe(duration.Seconds())
}
```

#### 12.4 Профилирование

```go
// Профилирование CPU
func startCPUProfile() (func(), error) {
    f, err := os.Create("cpu.prof")
    if err != nil {
        return nil, err
    }

    if err := pprof.StartCPUProfile(f); err != nil {
        f.Close()
        return nil, err
    }

    return func() {
        pprof.StopCPUProfile()
        f.Close()
    }, nil
}

// Профилирование памяти
func startMemProfile() (func(), error) {
    f, err := os.Create("mem.prof")
    if err != nil {
        return nil, err
    }

    return func() {
        runtime.GC()
        if err := pprof.WriteHeapProfile(f); err != nil {
            log.Printf("could not write memory profile: %v", err)
        }
        f.Close()
    }, nil
}
```

### 🔄 Масштабирование

#### 12.5 Горизонтальное масштабирование

```go
// Балансировка нагрузки между несколькими экземплярами
type LoadBalancer struct {
    clients []IBrokerClient
    current int
    mutex   sync.RWMutex
}

func (lb *LoadBalancer) GetClient() IBrokerClient {
    lb.mutex.Lock()
    defer lb.mutex.Unlock()

    client := lb.clients[lb.current]
    lb.current = (lb.current + 1) % len(lb.clients)

    return client
}
```

#### 12.6 Вертикальное масштабирование

```go
// Настройка производительности в зависимости от ресурсов
type PerformanceConfig struct {
    MaxConcurrentMessages int
    BatchSize            int
    FlushInterval        time.Duration
    ConnectionPoolSize   int
    ChannelPoolSize      int
}

func NewPerformanceConfig() *PerformanceConfig {
    // Автоматическое определение оптимальных параметров
    numCPU := runtime.NumCPU()

    return &PerformanceConfig{
        MaxConcurrentMessages: numCPU * 10,
        BatchSize:            numCPU * 5,
        FlushInterval:        100 * time.Millisecond,
        ConnectionPoolSize:   numCPU,
        ChannelPoolSize:      numCPU * 2,
    }
}
```

## 13. Тестирование

### 🧪 Unit тесты

#### 13.1 Тестирование клиента

```go
func TestRabbitMQClient(t *testing.T) {
    // Мок для тестирования
    mockConn := &MockConnection{}
    mockChannel := &MockChannel{}

    client := &RabbitMQClient{
        Conn: mockConn,
        Models: &models.Config{
            Services: map[string]models.ServiceSpec{
                "TestService": {
                    Queues:     []string{"test.queue"},
                    Exchanges:  []string{"test.exchange"},
                    Publishes:  []string{"test_event"},
                    Subscribes: []string{},
                },
            },
        },
    }

    // Тест создания канала
    produceChannel, err := client.NewProduceChannel()
    assert.NoError(t, err)
    assert.NotNil(t, produceChannel)

    // Тест закрытия клиента
    err = client.Close()
    assert.NoError(t, err)
}
```

#### 13.2 Тестирование обработки сообщений

```go
func TestMessageProcessing(t *testing.T) {
    // Настройка тестового окружения
    handler := func(ctx ibroker.ConsumeContext, payload map[string]string, headers map[string]string) {
        assert.Equal(t, "test_value", payload["test_key"])
        ctx.Ack()
    }

    // Создание мок-контекста
    mockCtx := &MockConsumeContext{}

    // Тест обработки
    payload := map[string]string{"test_key": "test_value"}
    headers := map[string]string{"test_header": "test_value"}

    handler(mockCtx, payload, headers)

    // Проверка вызова Ack
    assert.True(t, mockCtx.AckCalled)
}
```

### 🔄 Integration тесты

#### 13.3 Тестирование с реальным RabbitMQ

```go
func TestIntegration(t *testing.T) {
    // Запуск тестового RabbitMQ
    container := startTestRabbitMQ(t)
    defer container.Terminate()

    // Создание клиента
    client, err := broker_rmq.NewRabbitMQClient("TestService", container.URI)
    require.NoError(t, err)
    defer client.Close()

    // Тест отправки сообщения
    produceChannel, err := client.NewProduceChannel()
    require.NoError(t, err)
    defer produceChannel.Close()

    payload := map[string]string{"test": "value"}
    response, err := broker_rmq.SendMessageResponse[map[string]string](
        produceChannel,
        context.Background(),
        ibroker.BrokerEventApiRolesCreate,
        payload,
        nil,
        5*time.Second,
    )

    assert.NoError(t, err)
    assert.NotEmpty(t, response)
}
```

#### 13.4 Тестирование retry логики

```go
func TestRetryLogic(t *testing.T) {
    // Настройка тестового окружения
    retryCount := 0
    handler := func(ctx ibroker.ConsumeContext, payload map[string]string, headers map[string]string) {
        retryCount++
        if retryCount < 3 {
            ctx.Nack() // Симулируем ошибку
        } else {
            ctx.Ack() // Успешная обработка
        }
    }

    // Тест retry логики
    // ... реализация теста
}
```

### 📊 Benchmark тесты

#### 13.5 Тестирование производительности

```go
func BenchmarkSendMessage(b *testing.B) {
    client := setupTestClient(b)
    defer client.Close()

    produceChannel, err := client.NewProduceChannel()
    require.NoError(b, err)
    defer produceChannel.Close()

    payload := map[string]string{"test": "value"}

    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        _, err := broker_rmq.SendMessageResponse[map[string]string](
            produceChannel,
            context.Background(),
            ibroker.BrokerEventApiRolesCreate,
            payload,
            nil,
            5*time.Second,
        )
        if err != nil {
            b.Fatal(err)
        }
    }
}
```

#### 13.6 Тестирование памяти

```go
func BenchmarkMemoryUsage(b *testing.B) {
    client := setupTestClient(b)
    defer client.Close()

    b.ResetTimer()
    for i := 0; i < b.N; i++ {
        // Тест создания и уничтожения объектов
        produceChannel, _ := client.NewProduceChannel()
        produceChannel.Close()
    }
}
```

### 🎭 Mock объекты

#### 13.7 Создание моков

```go
// Мок для amqp.Connection
type MockConnection struct {
    channels []*MockChannel
}

func (m *MockConnection) Channel() (*amqp.Channel, error) {
    channel := &MockChannel{}
    m.channels = append(m.channels, channel)
    return channel, nil
}

func (m *MockConnection) Close() error {
    for _, ch := range m.channels {
        ch.Close()
    }
    return nil
}

// Мок для amqp.Channel
type MockChannel struct {
    publishedMessages []amqp.Publishing
    consumedMessages  chan amqp.Delivery
}

func (m *MockChannel) PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error {
    m.publishedMessages = append(m.publishedMessages, msg)
    return nil
}

func (m *MockChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error) {
    return m.consumedMessages, nil
}

func (m *MockChannel) Close() error {
    close(m.consumedMessages)
    return nil
}
```

---

## 14. Todo

#### 14.1 Code Review

- **Читаемость** — код должен быть понятным
- **Производительность** — избегайте ненужных аллокаций
- **Безопасность** — проверяйте входные данные
- **Тестируемость** — код должен быть легко тестируемым
- **Документация** — добавляйте комментарии к публичным API

### 📋 Roadmap

#### 14.2 Планируемые функции

- [ ] **v2.1.0** — Интеграция с Video3.Logger
- [ ] **v2.2.0** — Автоматическое переподключение (Circuit Breaker)
- [ ] **v2.3.0** — Поддержка RabbitMQ Streams
- [ ] **v2.4.0** — Rate Limiting
- [ ] **v3.0.0** — Поддержка других брокеров (Kafka, NATS)

#### 14.3 Известные проблемы

- [ ] **Issue #1** — Memory leak при частых переподключениях
- [ ] **Issue #2** — Race condition в retry логике
- [ ] **Issue #3** — Нет поддержки транзакций

| Проблема           | Причина                               | Последствие           | Решение                                       |
| ------------------ | ------------------------------------- | --------------------- | --------------------------------------------- |
| **Memory leak**    | Незакрытые горутины и контексты       | Рост памяти           | Контролировать жизненный цикл, WaitGroup      |
| **Race condition** | Параллельный доступ без синхронизации | Паники, потеря данных | Изоляция каналов, mutex                       |
| **Нет транзакций** | Нет `TxCommit/Rollback`               | Потеря сообщений      | Реализовать транзакции или publisher confirms |

#### 14.4 Задачи разработки

- [ ] **Автозапуск обновлений конфигурации** — Реализация фонового микро-сервиса автозапуска после редактирования конфигурационного файла, для создания новых очередей
- [ ] **DLQ Consumer** — Создание отдельного сервиса для чтения сообщений из Dead Letter Queue
- [ ] **Автоматическое переподключение** — Реализация в брокере функционала фонового переподключения к RabbitMQ
- [ ] **Список доступных событий** — Функция для вывода списка доступных событий на запись и подписку
- [ ] **Композиция amqp_channel** — Реализовать композицию `amqp_channel` вместо `ch *amqp.Channel` просто `*amqp.Channel`
- [ ] **Ленивая инициализация очередей** — Создавать не все queues сразу, а только те что у сервиса в publishes и subscribes
- [ ] **Валидация конфигурации** — В tests сделать утилиту проверки корректности составленного конфигурационного файла на необходимый брокеру формат
- [ ] **Типизация ответов** — В `Ack(response)` передать структуру ответа через generics, а не `any`

---

**Broker Client Library** — надежное решение для микросервисной архитектуры с RabbitMQ. Создано с ❤️ для Go-разработчиков.
