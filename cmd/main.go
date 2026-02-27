package main

import (
	"log"
	"net/http"

	"github.com/gin-gonic/gin"

	"wb-order-service/internal/cache"
	"wb-order-service/internal/kafka"
	"wb-order-service/internal/storage"
)

func main() {
	// 1. Подключаемся к БД
	// Параметры берем из docker-compose.yml
	db, err := storage.NewDB("localhost", "5432", "postgres", "postgres", "orders")
	if err != nil {
		log.Fatalf("Не удалось подключиться к БД: %v", err)
	}

	// 2. Инициализируем кэш
	c := cache.NewCache()

	// 3. Восстанавливаем кэш из БД (Warm up)
	log.Println("Восстановление кэша из БД...")
	ordersMap, err := db.RestoreCache()
	if err != nil {
		log.Printf("Ошибка восстановления кэша: %v", err)
	} else {
		// Заполняем кэш данными
		for _, order := range ordersMap {
			c.Set(order.OrderUID, order)
		}
		log.Printf("Кэш восстановлен. Загружено заказов: %d", len(ordersMap))
	}

	// 4. Запускаем Kafka Consumer в отдельной горутине (фоновый процесс)
	// brokers: localhost:9092, topic: orders_topic
	consumer := kafka.NewConsumer([]string{"localhost:9092"}, "orders_topic", db, c)
	go consumer.Start()

	// 5. Настраиваем HTTP сервер (Gin)
	router := gin.Default()

	// Раздаем статику (наш index.html)
	router.StaticFile("/", "./static/index.html")

	// API для получения заказа по ID
	router.GET("/order/:id", func(ctx *gin.Context) {
		id := ctx.Param("id")

		// Сначала ищем в кэше (быстро)
		order, found := c.Get(id)
		if !found {
			ctx.JSON(http.StatusNotFound, gin.H{"error": "Заказ не найден"})
			return
		}

		ctx.JSON(http.StatusOK, order)
	})

	// Запускаем сервер на порту 8081
	log.Println("HTTP сервер запущен на http://localhost:8081")
	if err := router.Run(":8081"); err != nil {
		log.Fatalf("Ошибка сервера: %v", err)
	}
}
