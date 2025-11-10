package broker_service

import (
	"context"
	"errors"
	"fmt"
	"time"
)

/*
@brief Выполняет graceful shutdown клиента
Предотвращает принятие новой работы и ждёт завершения активной работы.
Функция использует sync.Once для гарантии однократного выполнения shutdown.
Если контекст истекает - принудительно закроет соединение.
@param ctx Контекст для передачи логгера и управления таймаутом
@return error Ошибка при завершении работы или таймауте
@note Использует sync.Once для гарантии однократного выполнения
@warning Принудительное закрытие может привести к потере необработанных сообщений
*/
func (selfRMQClient *RabbitMQClient) Shutdown(ctx context.Context) error {
	if selfRMQClient == nil {
		return errors.New("client is nil")
	}

	// собирает все ошибки и вернёт пользователю
	var shutdown_err error

	// sync.Once гарантирует, что shutdown выщовится только 1 раз
	selfRMQClient.shutdownOnce.Do(func() {
		fmt.Printf("[INFO][Shutdown][%s] Инициировано корректное завершение работы...\n", time.Now().Format("2006-01-02 15:04:05"))

		// Атомарно устанавливаем флаг завершения
		// Сигнал для всех горутин, что нужно прекратить принимать новую работу
		// AddTask будет игнорировать новые задачи
		selfRMQClient.shuttingDown.Store(true)

		// shutdownCtx создаётся в NewRabbitMQClient и используется всеми обработчиками.
		// Здесь мы просто вызываем cancel(), чтобы известить всех о завершении.
		if selfRMQClient.shutdownCancel != nil {
			fmt.Printf("[INFO][Shutdown][%s] Отправляем сигнал завершения всем горутинам...\n", time.Now().Format("2006-01-02 15:04:05"))
			selfRMQClient.shutdownCancel()
		}
		// Запускаем ожидание завершения всех задач
		done := make(chan struct{})
		go func() {
			// Ждём , пока все задачи, которые вызвали AddTask(), вызвали DoneTask()
			selfRMQClient.wg.Wait()
			close(done)
		}()

		// Конкурентное ожидание - либо завершение задач, либо таймаут
		select {
		case <-done:
			// идеальный случай graceful shutdown
			fmt.Printf("[INFO][Shutdown][%s] Все задачи завершены в пределах таймаута\n", time.Now().Format("2006-01-02 15:04:05"))
		case <-ctx.Done():
			// таймаут или принудительная отмена, происходит когда внешний контекст истекает (или пользователь нажал Ctrl+C)
			shutdown_err = fmt.Errorf("graceful shutdown timed out or cancelled: %w", ctx.Err())
			fmt.Printf("[WARN][Shutdown][%s] Достигнут лимит таймаут или отмена; принудительное закрытие. %v\n", time.Now().Format("2006-01-02 15:04:05"), shutdown_err)
		}

		// уведомляем все горутины о завершении shutdown процессы. Все горутины слушащие shutdownCtx узнают о завершении и выполнят очистку ресурсов
		if selfRMQClient.shutdownCancel != nil {
			selfRMQClient.shutdownCancel()
		}

		// Принудительно закрываем соединение с RabbitMQ. Даже если graceful не удался, нужно освободить системные ресурсы
		fmt.Printf("[INFO][Shutdown][%s] Принудительно закрываем соединение...\n", time.Now().Format("2006-01-02 15:04:05"))

		// Закрываем соединение - это должно закрыть все каналы и завершить горутины
		var close_err error
		if selfRMQClient.CloseFunc != nil {
			close_err = selfRMQClient.CloseFunc()
		} else {
			if selfRMQClient.Conn != nil {
				close_err = selfRMQClient.Conn.Close()
			}
		}

		if close_err != nil {
			if shutdown_err != nil {
				shutdown_err = errorsJoin(shutdown_err, close_err)
			} else {
				shutdown_err = close_err
			}
		}
	})

	return shutdown_err
}

/*
@brief Регистрирует новую задачу для отслеживания во время graceful shutdown
Добавляет задачу в WaitGroup для отслеживания активных операций.
Функция проверяет состояние shutdown и не принимает новые задачи, если shutdown уже начался.
Используется для корректного отслеживания активных горутин и операций.
@note Используется для отслеживания активных задач во время graceful shutdown
@warning Если shutdown уже начался, новые задачи не будут приняты
*/
func (selfRMQClient *RabbitMQClient) AddTask() {
	if selfRMQClient == nil {
		return
	}

	// Если shutdown уже началася, мы не должны принимать новые задачи
	if selfRMQClient.shuttingDown.Load() {
		return
	}

	selfRMQClient.wg.Add(1)
}

/*
@brief Отмечает завершение задачи для корректного отслеживания
Уменьшает счетчик активных задач в WaitGroup.
Функция должна вызываться в паре с AddTask для корректного отслеживания.
Обеспечивает корректное завершение graceful shutdown.
@note Вызывается в паре с AddTask для корректного отслеживания
@warning Невызов DoneTask приведет к зависанию graceful shutdown
*/
func (selfRMQClient *RabbitMQClient) DoneTask() {
	if selfRMQClient == nil {
		return
	}

	selfRMQClient.wg.Done()
}

/*
@brief Возвращает true, если клиент находится в процессе завершения работы
Проверяет атомарный флаг состояния завершения работы клиента.
Используется для предотвращения создания новых каналов и задач во время shutdown.
@return bool true, если идет процесс shutdown, false - если клиент работает нормально
@note Используется для предотвращения создания новых каналов и задач во время shutdown
@warning Проверка состояния должна быть атомарной для корректной работы
*/
func (selfRMQClient *RabbitMQClient) IsShuttingDown() bool {
	if selfRMQClient == nil {
		return true
	}
	// Флаг устанавливается в true в начале процесса Shutdown()
	return selfRMQClient.shuttingDown.Load()
}

/*
@brief Объединяет две ошибки в одну, совместимый с версиями Go до 1.20
Объединяет две ошибки в одну структурированную ошибку.
Функция обеспечивает совместимость с версиями Go до 1.20, где нет встроенной функции errors.Join.
Обрабатывает случаи, когда одна или обе ошибки равны nil.
@param err1 Первая ошибка для объединения
@param err2 Вторая ошибка для объединения
@return error Объединенную ошибку или nil, если обе ошибки nil
@note Функция обеспечивает совместимость с версиями Go до 1.20
@warning Порядок ошибок в объединенном сообщении может варьироваться
*/
func errorsJoin(err1, err2 error) error {
	if err1 == nil {
		return err2
	}

	if err2 == nil {
		return err1
	}

	return fmt.Errorf("%v; %v", err1, err2)
}
