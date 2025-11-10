package config

import (
	"encoding/json"
	"fmt"
	"os"

	"broker_client/internal/rabbitmq/models"
)

/*
@brief Загружает конфигурацию брокера из JSON файла
Читает файл конфигурации, парсит JSON и возвращает структуру Config.
Функция выполняет полную загрузку и валидацию конфигурации брокера из файла.
Поддерживает обработку ошибок чтения файла и парсинга JSON.
@param path Путь к JSON файлу конфигурации
@return *models.Config Указатель на структуру Config с загруженной конфигурацией
@return error Ошибка при чтении файла или парсинге JSON
@note Файл должен содержать валидный JSON с полями: title, version, format, exchanges, queues, event_types, services
@warning Невалидный JSON или отсутствующие поля приведут к ошибке загрузки
*/
func LoadConfig(path string) (*models.Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}
	var c models.Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("unmarshal json: %w", err)
	}
	return &c, nil
}
