package kafka

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"

	"wb-order-service/internal/cache"
	"wb-order-service/internal/models"
	"wb-order-service/internal/storage"
)

// Consumer структура нашего подписчика
type Consumer struct {
	reader *kafka.Reader
	db     *storage.DB
	cache  *cache.MemoryCache
}

// NewConsumer создает нового подписчика
func NewConsumer(brokers []string, topic string, db *storage.DB, cache *cache.MemoryCache) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  "order-service-group", // Группа нужна, чтобы Кафка помнила, что мы уже прочитали
		MinBytes: 10e3,                  // 10KB
		MaxBytes: 10e6,                  // 10MB
	})

	return &Consumer{
		reader: r,
		db:     db,
		cache:  cache,
	}
}

// Start запускает бесконечный цикл чтения сообщений
func (c *Consumer) Start() {
	log.Println("Запуск Kafka Consumer...")

	// Бесконечный цикл
	for {
		// 1. Читаем сообщение (блокирующая операция, ждет пока что-то придет)
		m, err := c.reader.FetchMessage(context.Background())
		if err != nil {
			log.Printf("Ошибка при чтении сообщения: %v", err)
			continue
		}

		log.Printf("Получено сообщение из Kafka. Размер: %d байт", len(m.Value))

		// 2. Пробуем превратить JSON в структуру Order
		var order models.Order
		if err := json.Unmarshal(m.Value, &order); err != nil {
			// Если пришел мусор — логируем ошибку
			log.Printf("Ошибка десериализации (невалидный JSON): %v", err)

			// Подтверждаем сообщение, чтобы не застрять на нем вечно (требование задания: игнорировать невалид)
			c.reader.CommitMessages(context.Background(), m)
			continue
		}

		// 3. Сохраняем в БД (PostgreSQL)
		if err := c.db.SaveOrder(order); err != nil {
			log.Printf("Ошибка сохранения в БД: %v", err)
			// Если ошибка БД — мы НЕ подтверждаем сообщение. Кафка отдаст его нам снова позже.
			// Это гарантирует целостность данных.
			continue
		}

		// 4. Обновляем Кэш (In-Memory)
		c.cache.Set(order.OrderUID, order)
		log.Printf("Заказ %s успешно сохранен в БД и Кэш", order.OrderUID)

		// 5. Подтверждаем успешную обработку (Commit offset)
		if err := c.reader.CommitMessages(context.Background(), m); err != nil {
			log.Printf("Ошибка при коммите сообщения: %v", err)
		}
	}
}
