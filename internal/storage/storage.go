package storage

import (
	"fmt"
	"log"

	"wb-order-service/internal/models"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq" // Драйвер для PostgreSQL
)

// Схема БД (таблицы создадутся автоматически при запуске)
const schema = `
CREATE TABLE IF NOT EXISTS orders (
    order_uid VARCHAR(255) PRIMARY KEY,
    track_number VARCHAR(255),
    entry VARCHAR(255),
    locale VARCHAR(255),
    internal_signature VARCHAR(255),
    customer_id VARCHAR(255),
    delivery_service VARCHAR(255),
    shardkey VARCHAR(255),
    sm_id INT,
    date_created TIMESTAMP,
    oof_shard VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS deliveries (
    order_uid VARCHAR(255) PRIMARY KEY REFERENCES orders(order_uid) ON DELETE CASCADE,
    name VARCHAR(255), phone VARCHAR(255), zip VARCHAR(255),
    city VARCHAR(255), address VARCHAR(255), region VARCHAR(255), email VARCHAR(255)
);

CREATE TABLE IF NOT EXISTS payments (
    transaction VARCHAR(255) PRIMARY KEY,
    order_uid VARCHAR(255) REFERENCES orders(order_uid) ON DELETE CASCADE,
    request_id VARCHAR(255), currency VARCHAR(255), provider VARCHAR(255),
    amount INT, payment_dt BIGINT, bank VARCHAR(255),
    delivery_cost INT, goods_total INT, custom_fee INT
);

CREATE TABLE IF NOT EXISTS items (
    chrt_id BIGINT PRIMARY KEY,
    order_uid VARCHAR(255) REFERENCES orders(order_uid) ON DELETE CASCADE,
    track_number VARCHAR(255), price INT, rid VARCHAR(255), name VARCHAR(255),
    sale INT, size VARCHAR(255), total_price INT, nm_id BIGINT,
    brand VARCHAR(255), status INT
);
`

// DB структура для работы с базой
type DB struct {
	*sqlx.DB
}

// NewDB подключается к PostgreSQL и создает таблицы
func NewDB(host, port, user, password, dbname string) (*DB, error) {
	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, password, dbname)

	db, err := sqlx.Connect("postgres", dsn)
	if err != nil {
		return nil, err
	}

	// Выполняем создание таблиц
	db.MustExec(schema)
	log.Println("Успешное подключение к БД и проверка таблиц")

	return &DB{db}, nil
}

// SaveOrder сохраняет весь заказ в БД используя ТРАНЗАКЦИЮ (требование задания)
func (db *DB) SaveOrder(o models.Order) error {
	// Начинаем транзакцию
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	// Если что-то пойдет не так, транзакция откатится
	defer tx.Rollback()

	// 1. Сохраняем сам заказ (Order)
	_, err = tx.NamedExec(`INSERT INTO orders (order_uid, track_number, entry, locale, internal_signature, customer_id, delivery_service, shardkey, sm_id, date_created, oof_shard) 
		VALUES (:order_uid, :track_number, :entry, :locale, :internal_signature, :customer_id, :delivery_service, :shardkey, :sm_id, :date_created, :oof_shard) 
		ON CONFLICT (order_uid) DO NOTHING`, o)
	if err != nil {
		return fmt.Errorf("ошибка вставки заказа: %w", err)
	}

	// 2. Сохраняем доставку
	_, err = tx.Exec(`INSERT INTO deliveries (order_uid, name, phone, zip, city, address, region, email) 
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (order_uid) DO NOTHING`,
		o.OrderUID, o.Delivery.Name, o.Delivery.Phone, o.Delivery.Zip, o.Delivery.City, o.Delivery.Address, o.Delivery.Region, o.Delivery.Email)
	if err != nil {
		return fmt.Errorf("ошибка вставки доставки: %w", err)
	}

	// 3. Сохраняем оплату
	_, err = tx.Exec(`INSERT INTO payments (transaction, order_uid, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee) 
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (transaction) DO NOTHING`,
		o.Payment.Transaction, o.OrderUID, o.Payment.RequestID, o.Payment.Currency, o.Payment.Provider, o.Payment.Amount, o.Payment.PaymentDt, o.Payment.Bank, o.Payment.DeliveryCost, o.Payment.GoodsTotal, o.Payment.CustomFee)
	if err != nil {
		return fmt.Errorf("ошибка вставки оплаты: %w", err)
	}

	// 4. Сохраняем товары (в цикле)
	for _, item := range o.Items {
		_, err = tx.Exec(`INSERT INTO items (chrt_id, order_uid, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status) 
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12) ON CONFLICT (chrt_id) DO NOTHING`,
			item.ChrtID, o.OrderUID, item.TrackNumber, item.Price, item.Rid, item.Name, item.Sale, item.Size, item.TotalPrice, item.NmID, item.Brand, item.Status)
		if err != nil {
			return fmt.Errorf("ошибка вставки товара: %w", err)
		}
	}

	// Подтверждаем транзакцию (сохраняем всё)
	return tx.Commit()
}

// RestoreCache загружает все заказы из БД при старте приложения
func (db *DB) RestoreCache() (map[string]models.Order, error) {
	cache := make(map[string]models.Order)

	// Получаем все базовые заказы
	var orders []models.Order
	err := db.Select(&orders, "SELECT * FROM orders")
	if err != nil {
		return nil, err
	}

	// Проходимся по каждому заказу и догружаем для него данные
	for _, o := range orders {
		// Доставка
		db.Get(&o.Delivery, "SELECT name, phone, zip, city, address, region, email FROM deliveries WHERE order_uid=$1", o.OrderUID)

		// Оплата
		db.Get(&o.Payment, "SELECT transaction, request_id, currency, provider, amount, payment_dt, bank, delivery_cost, goods_total, custom_fee FROM payments WHERE order_uid=$1", o.OrderUID)

		// Товары
		db.Select(&o.Items, "SELECT chrt_id, track_number, price, rid, name, sale, size, total_price, nm_id, brand, status FROM items WHERE order_uid=$1", o.OrderUID)

		cache[o.OrderUID] = o
	}

	return cache, nil
}
