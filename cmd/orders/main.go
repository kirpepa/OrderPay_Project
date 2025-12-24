package main

import (
	"OrderPay_Project/pkg/models"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	db         *pgxpool.Pool
	ch         *amqp.Channel
	connRabbit *amqp.Connection
	upgrader   = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	wsClients = make(map[int]map[*websocket.Conn]struct{})
	wsMutex   sync.Mutex
	wg        sync.WaitGroup
)

func connectWithRetry(fn func() error) error {
	var lastErr error
	for i := 0; i < 15; i++ {
		if lastErr = fn(); lastErr == nil {
			return nil
		}
		log.Printf("Подключение не удалось (попытка %d): %v", i+1, lastErr)
		time.Sleep(2 * time.Second)
	}
	return lastErr
}

func main() {
	err := connectWithRetry(func() error {
		var e error
		db, e = pgxpool.New(context.Background(), os.Getenv("DATABASE_URL"))
		if e != nil {
			return e
		}
		return db.Ping(context.Background())
	})
	if err != nil {
		log.Fatal("FATAL: Ошибка БД:", err)
	}

	err = connectWithRetry(func() error {
		var e error
		connRabbit, e = amqp.Dial(os.Getenv("RABBITMQ_URL"))
		return e
	})
	if err != nil {
		log.Fatal("FATAL: Ошибка RabbitMQ:", err)
	}

	ch, err = connRabbit.Channel()
	if err != nil {
		log.Fatal("FATAL: Ошибка канала:", err)
	}

	reqQ, err := ch.QueueDeclare("payment_requests", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	resultQ, err := ch.QueueDeclare("payment_results", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	wg.Add(2)
	go processOutbox(ctx, reqQ.Name)
	go consumeResults(ctx, resultQ.Name)

	r := mux.NewRouter()
	r.HandleFunc("/orders", createOrder).Methods("POST")
	r.HandleFunc("/orders", getOrders).Methods("GET")
	r.HandleFunc("/orders/{id}", getOrder).Methods("GET")
	r.HandleFunc("/ws", handleWebSocket)

	srv := &http.Server{Addr: ":8080", Handler: r}

	go func() {
		log.Println("Order Service запущен на :8080")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Ошибка сервера: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	<-quit

	log.Println("Получен сигнал завершения. Останавливаем воркеры...")
	cancel()
	wg.Wait()

	log.Println("Останавливаем HTTP сервер...")
	srv.Shutdown(context.Background())

	log.Println("Закрываем соединения...")
	ch.Close()
	connRabbit.Close()
	db.Close()
	log.Println("Order Service остановлен.")
}

func createOrder(w http.ResponseWriter, r *http.Request) {
	var req models.Order
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	tx, err := db.Begin(context.Background())
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer tx.Rollback(context.Background())

	var orderID int
	err = tx.QueryRow(context.Background(),
		"INSERT INTO orders (user_id, amount, status, description) VALUES ($1, $2, 'NEW', $3) RETURNING id",
		req.UserID, req.Amount, req.Description).Scan(&orderID)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	payload := models.PaymentRequest{OrderID: orderID, UserID: req.UserID, Amount: req.Amount}
	payloadBytes, _ := json.Marshal(payload)

	_, err = tx.Exec(context.Background(),
		"INSERT INTO order_outbox (order_id, event_type, payload) VALUES ($1, 'PAYMENT_REQUEST', $2)",
		orderID, payloadBytes)
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	if err := tx.Commit(context.Background()); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	req.ID = orderID
	req.Status = "NEW"
	json.NewEncoder(w).Encode(req)
}

func getOrders(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query(context.Background(), "SELECT id, user_id, amount, status, description FROM orders")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	defer rows.Close()
	var orders []models.Order
	for rows.Next() {
		var o models.Order
		if err := rows.Scan(&o.ID, &o.UserID, &o.Amount, &o.Status, &o.Description); err == nil {
			orders = append(orders, o)
		}
	}
	json.NewEncoder(w).Encode(orders)
}

func getOrder(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	var o models.Order
	err := db.QueryRow(context.Background(), "SELECT id, user_id, amount, status, description FROM orders WHERE id=$1", vars["id"]).
		Scan(&o.ID, &o.UserID, &o.Amount, &o.Status, &o.Description)
	if err != nil {
		http.Error(w, "Not found", 404)
		return
	}
	json.NewEncoder(w).Encode(o)
}

func handleWebSocket(w http.ResponseWriter, r *http.Request) {
	orderIDStr := r.URL.Query().Get("order_id")
	orderID, err := strconv.Atoi(orderIDStr)
	if err != nil {
		return
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	addClient(orderID, conn)
	go func() {
		defer func() { removeClient(orderID, conn); conn.Close() }()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				break
			}
		}
	}()
}

func addClient(orderID int, conn *websocket.Conn) {
	wsMutex.Lock()
	defer wsMutex.Unlock()
	if wsClients[orderID] == nil {
		wsClients[orderID] = make(map[*websocket.Conn]struct{})
	}
	wsClients[orderID][conn] = struct{}{}
}

func removeClient(orderID int, conn *websocket.Conn) {
	wsMutex.Lock()
	defer wsMutex.Unlock()
	if clients, ok := wsClients[orderID]; ok {
		delete(clients, conn)
		if len(clients) == 0 {
			delete(wsClients, orderID)
		}
	}
}

func processOutbox(ctx context.Context, queueName string) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		tx, err := db.Begin(context.Background())
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		rows, err := tx.Query(context.Background(),
			"SELECT id, payload FROM order_outbox WHERE processed = FALSE LIMIT 10 FOR UPDATE SKIP LOCKED")
		if err != nil {
			tx.Rollback(context.Background())
			time.Sleep(time.Second)
			continue
		}

		var processedIDs []int
		for rows.Next() {
			var id int
			var payload []byte
			if err := rows.Scan(&id, &payload); err != nil {
				continue
			}

			if err := ch.Publish("", queueName, false, false, amqp.Publishing{
				ContentType: "application/json", Body: payload,
			}); err != nil {
				log.Println("Ошибка публикации RabbitMQ:", err)
				continue
			}
			processedIDs = append(processedIDs, id)
		}
		rows.Close()

		for _, id := range processedIDs {
			tx.Exec(context.Background(), "UPDATE order_outbox SET processed = TRUE WHERE id = $1", id)
		}

		if err := tx.Commit(context.Background()); err != nil {
			tx.Rollback(context.Background())
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func consumeResults(ctx context.Context, queueName string) {
	defer wg.Done()
	msgs, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-msgs:
			if !ok {
				return
			}

			var res models.PaymentResult
			if err := json.Unmarshal(d.Body, &res); err != nil {
				d.Nack(false, false)
				continue
			}

			status := "FINISHED"
			if res.Status == "FAIL" {
				status = "CANCELLED"
			}

			if _, err := db.Exec(context.Background(), "UPDATE orders SET status = $1 WHERE id = $2", status, res.OrderID); err != nil {
				d.Nack(false, true)
				continue
			}

			wsMutex.Lock()
			if clients, ok := wsClients[res.OrderID]; ok {
				for conn := range clients {
					conn.WriteJSON(map[string]interface{}{"order_id": res.OrderID, "status": status})
				}
			}
			wsMutex.Unlock()
			d.Ack(false)
		}
	}
}
