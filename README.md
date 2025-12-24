# OrderPay Project (HW-4) Пантелеев Кирилл Максимович БПИ246

Система асинхронной обработки заказов с микросервисной архитектурой.

## Технологии
- **Go** (Orders Service, Payments Service)
- **PostgreSQL** (Transactional Outbox/Inbox)
- **RabbitMQ** (Message Broker)
- **WebSocket** (Real-time уведомления)
- **Docker Compose** (Инфраструктура)

## Запуск
```bash
docker compose up
```
Фронтенд будет доступен по адресу: http://localhost:8085

## Сценарий проверки (Тесты)

1. **Создание аккаунта (баланс 0)**
```bash
curl -X POST http://localhost:8081/account -d '{"user_id": 1}'
```

2. **Пополнение баланса (+1000)**
```bash
curl -X POST http://localhost:8081/deposit -d '{"user_id": 1, "amount": 1000}'
```

3. **Подключение WebSocket**
Откройте http://localhost:8085, введите ID заказа (например, 1) и нажмите "Подключиться".

4. **Создание заказа (Цена 300)**
```bash
curl -X POST http://localhost:8080/orders -d '{"user_id": 1, "amount": 300, "description": "Test"}'
```
*Ожидание: Зеленое уведомление FINISHED.*

5. **Попытка покупки без денег**
Откройте http://localhost:8085, введите ID заказа (например, 2) и нажмите "Подключиться".
```bash
curl -X POST http://localhost:8081/account -d '{"user_id": 2}'
curl -X POST http://localhost:8080/orders -d '{"user_id": 2, "amount": 50000, "description": "Too expensive"}'
```
*Ожидание: Красное уведомление CANCELLED.*