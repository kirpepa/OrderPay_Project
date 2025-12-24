package main

import (
	"OrderPay_Project/pkg/models"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	db         *pgxpool.Pool
	ch         *amqp.Channel
	connRabbit *amqp.Connection
	wg         sync.WaitGroup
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
		log.Fatal(err)
	}

	reqQ, err := ch.QueueDeclare("payment_requests", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	resQ, err := ch.QueueDeclare("payment_results", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	wg.Add(2)
	go processOutbox(ctx, resQ.Name)
	go consumeRequests(ctx, reqQ.Name)

	r := mux.NewRouter()
	r.HandleFunc("/account", createAccount).Methods("POST")
	r.HandleFunc("/account/{id}", getAccount).Methods("GET")
	r.HandleFunc("/deposit", deposit).Methods("POST")

	srv := &http.Server{Addr: ":8081", Handler: r}

	go func() {
		log.Println("Payment Service запущен на :8081")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Ошибка сервера: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, syscall.SIGTERM)
	<-quit

	log.Println("Завершение работы...")
	cancel()
	wg.Wait()
	srv.Shutdown(context.Background())
	ch.Close()
	connRabbit.Close()
	db.Close()
	log.Println("Payment Service остановлен.")
}

func createAccount(w http.ResponseWriter, r *http.Request) {
	var req struct {
		UserID int `json:"user_id"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	_, err := db.Exec(context.Background(), "INSERT INTO accounts (user_id, balance) VALUES ($1, 0)", req.UserID)
	if err != nil {
		http.Error(w, "Exists", 409)
		return
	}
	w.WriteHeader(201)
}

func getAccount(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id, _ := strconv.Atoi(vars["id"])
	var bal int
	if err := db.QueryRow(context.Background(), "SELECT balance FROM accounts WHERE user_id=$1", id).Scan(&bal); err != nil {
		http.Error(w, "Not found", 404)
		return
	}
	json.NewEncoder(w).Encode(map[string]int{"user_id": id, "balance": bal})
}

func deposit(w http.ResponseWriter, r *http.Request) {
	var req struct {
		UserID int `json:"user_id"`
		Amount int `json:"amount"`
	}
	json.NewDecoder(r.Body).Decode(&req)
	_, err := db.Exec(context.Background(), "UPDATE accounts SET balance = balance + $1 WHERE user_id = $2", req.Amount, req.UserID)
	if err != nil {
		http.Error(w, "Error", 500)
		return
	}
	w.WriteHeader(200)
}

func consumeRequests(ctx context.Context, queueName string) {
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

			var req models.PaymentRequest
			if err := json.Unmarshal(d.Body, &req); err != nil {
				d.Nack(false, false)
				continue
			}

			msgID := fmt.Sprintf("%d-%d-%d", req.OrderID, req.UserID, req.Amount)

			tx, err := db.Begin(context.Background())
			if err != nil {
				d.Nack(false, true)
				continue
			}

			tag, err := tx.Exec(context.Background(), "INSERT INTO payment_inbox (message_id) VALUES ($1) ON CONFLICT (message_id) DO NOTHING", msgID)
			if err != nil {
				tx.Rollback(context.Background())
				d.Nack(false, true)
				continue
			}

			if tag.RowsAffected() == 0 {
				tx.Rollback(context.Background())
				d.Ack(false)
				continue
			}

			res := models.PaymentResult{OrderID: req.OrderID, Status: "SUCCESS"}
			cmd, err := tx.Exec(context.Background(),
				"UPDATE accounts SET balance = balance - $1 WHERE user_id = $2 AND balance >= $1",
				req.Amount, req.UserID)

			if err != nil || cmd.RowsAffected() == 0 {
				res.Status = "FAIL"
			}

			payload, _ := json.Marshal(res)
			if _, err := tx.Exec(context.Background(), "INSERT INTO payment_outbox (event_type, payload) VALUES ('PAYMENT_RESULT', $1)", payload); err != nil {
				tx.Rollback(context.Background())
				d.Nack(false, true)
				continue
			}

			if err := tx.Commit(context.Background()); err != nil {
				d.Nack(false, true)
				continue
			}
			d.Ack(false)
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
			"SELECT id, payload FROM payment_outbox WHERE processed = FALSE LIMIT 10 FOR UPDATE SKIP LOCKED")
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
				log.Println("Ошибка публикации:", err)
				continue
			}
			processedIDs = append(processedIDs, id)
		}
		rows.Close()

		for _, id := range processedIDs {
			tx.Exec(context.Background(), "UPDATE payment_outbox SET processed = TRUE WHERE id = $1", id)
		}

		if err := tx.Commit(context.Background()); err != nil {
			tx.Rollback(context.Background())
		}
		time.Sleep(500 * time.Millisecond)
	}
}
