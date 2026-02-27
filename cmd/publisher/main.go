package main

import (
	"context"
	"log"
	"os"

	"github.com/segmentio/kafka-go"
)

func main() {
	// 1. Читаем наш тестовый JSON файл
	data, err := os.ReadFile("model.json")
	if err != nil {
		log.Fatalf("Ошибка чтения файла: %v. Убедитесь, что запускаете скрипт из корня проекта", err)
	}

	// 2. Настраиваем отправщика (Writer) в Kafka
	w := &kafka.Writer{
		Addr:     kafka.TCP("localhost:9092"),
		Topic:    "orders_topic",
		Balancer: &kafka.LeastBytes{},
	}

	// 3. Отправляем сообщение
	err = w.WriteMessages(context.Background(),
		kafka.Message{
			Value: data, // Тело нашего JSON
		},
	)
	if err != nil {
		log.Fatalf("Ошибка отправки в Kafka: %v", err)
	}

	log.Println("Успех! Тестовое сообщение отправлено в Kafka.")

	// Закрываем соединение
	if err := w.Close(); err != nil {
		log.Fatal("Ошибка закрытия writer:", err)
	}
}
