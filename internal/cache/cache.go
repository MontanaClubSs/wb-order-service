package cache

import (
	"sync"
	"wb-order-service/internal/models"
)

// MemoryCache структура нашего кэша
type MemoryCache struct {
	sync.RWMutex
	orders map[string]models.Order
}

// NewCache создает новый экземпляр кэша
func NewCache() *MemoryCache {
	return &MemoryCache{
		orders: make(map[string]models.Order),
	}
}

// Set сохраняет заказ в кэш
func (c *MemoryCache) Set(orderUID string, order models.Order) {
	c.Lock()         // Блокируем мапу для записи
	defer c.Unlock() // Обязательно снимаем блокировку при выходе
	c.orders[orderUID] = order
}

// Get получает заказ из кэша по ID
func (c *MemoryCache) Get(orderUID string) (models.Order, bool) {
	c.RLock() // Блокируем мапу только для чтения
	defer c.RUnlock()
	order, exists := c.orders[orderUID]
	return order, exists
}
