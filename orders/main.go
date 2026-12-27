// Orders: takes them, keeps them in MySQL, tells everybody else through RabbitMQ, and follows how far they are.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	_ "github.com/go-sql-driver/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
)

type order struct {
	ID          string `json:"id"`
	Customer    string `json:"customer"`
	DishID      int    `json:"dish_id"`
	Dish        string `json:"dish"`
	Icon        string `json:"icon"`
	PriceCents  int    `json:"price_cents"`
	CookSeconds int    `json:"cook_seconds,omitempty"`
	State       string `json:"state,omitempty"`
	Courier     string `json:"courier,omitempty"`
	PlacedAt    int64  `json:"placed_at"` // milliseconds
	ChangedAt   int64  `json:"changed_at,omitempty"`
}

var (
	db    *sql.DB
	mu    sync.Mutex
	queue *amqp.Channel // nil while there is no connection
)

// The events, and the state of the order that each one means.
var states = map[string]string{"order.cooking": "cooking", "order.cooked": "ready", "order.collected": "on the way", "order.delivered": "delivered"}

// rank keeps an event that comes late from taking an order back.
const rank = "FIELD(?, 'placed', 'cooking', 'ready', 'on the way', 'delivered') > FIELD(state, 'placed', 'cooking', 'ready', 'on the way', 'delivered')"

func follow() error {
	link, err := amqp.Dial(os.Getenv("RABBITMQ"))
	if err != nil {
		return err
	}
	defer link.Close()
	ch, err := link.Channel()
	if err != nil {
		return err
	}
	if err = ch.ExchangeDeclare("platter", "topic", true, false, false, false, nil); err != nil {
		return err
	}
	// The queues of the others are made here too, so no order is lost if one of them starts later.
	for name, key := range map[string]string{"orders": "order.*", "kitchen": "order.placed", "couriers": "order.cooked", "receipts": "order.delivered", "stats": "order.*"} {
		if _, err = ch.QueueDeclare(name, true, false, false, false, nil); err != nil {
			return err
		}
		if err = ch.QueueBind(name, key, "platter", false, nil); err != nil {
			return err
		}
	}
	events, err := ch.Consume("orders", "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	out, err := link.Channel()
	if err != nil {
		return err
	}
	if err = out.Confirm(false); err != nil {
		return err
	}
	mu.Lock()
	queue = out
	mu.Unlock()
	defer func() { mu.Lock(); queue = nil; mu.Unlock() }()
	log.Print("connected to RabbitMQ")
	for e := range events {
		var o order
		if state := states[e.RoutingKey]; state != "" && json.Unmarshal(e.Body, &o) == nil {
			if _, err := db.Exec("UPDATE orders SET state = ?, courier = IF(? = '', courier, ?), changed_at = ? WHERE id = ? AND "+rank,
				state, o.Courier, o.Courier, time.Now().UnixMilli(), o.ID, state); err != nil {
				return err
			}
		}
		if err := e.Ack(false); err != nil {
			return err
		}
	}
	return errors.New("the connection ended")
}

// tell returns only when RabbitMQ has the message.
func tell(ctx context.Context, key string, o order) error {
	body, _ := json.Marshal(o)
	mu.Lock()
	defer mu.Unlock()
	if queue == nil {
		return errors.New("no connection to RabbitMQ")
	}
	sent, err := queue.PublishWithDeferredConfirmWithContext(ctx, "platter", key, true, false, amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body})
	if err != nil {
		return err
	}
	ok, err := sent.WaitContext(ctx)
	if err == nil && !ok {
		err = errors.New("RabbitMQ did not take the order")
	}
	return err
}

func place(w http.ResponseWriter, r *http.Request) {
	var o order
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&o) != nil || strings.TrimSpace(o.Customer) == "" || len(o.Customer) > 60 {
		say(w, 400, map[string]string{"error": "customer and dish_id are needed"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	err := db.QueryRowContext(ctx, "SELECT name, icon, price_cents, cook_seconds FROM dishes WHERE id = ?", o.DishID).Scan(&o.Dish, &o.Icon, &o.PriceCents, &o.CookSeconds)
	if errors.Is(err, sql.ErrNoRows) {
		say(w, 404, map[string]string{"error": "there is no such dish"})
		return
	}
	id := make([]byte, 4)
	rand.Read(id)
	o.ID, o.PlacedAt, o.State, o.Courier = hex.EncodeToString(id), time.Now().UnixMilli(), "placed", ""
	if err == nil {
		_, err = db.ExecContext(ctx, "INSERT INTO orders (id, customer, dish_id, dish, icon, price_cents, state, placed_at, changed_at) VALUES (?, ?, ?, ?, ?, ?, 'placed', ?, ?)",
			o.ID, o.Customer, o.DishID, o.Dish, o.Icon, o.PriceCents, o.PlacedAt, o.PlacedAt)
	}
	if err == nil {
		if err = tell(ctx, "order.placed", o); err != nil { // Nobody will cook it, so it must not look as if.
			db.Exec("DELETE FROM orders WHERE id = ?", o.ID)
		}
	}
	if err != nil {
		log.Printf("order not taken: %v", err)
		say(w, 503, map[string]string{"error": "the order was not taken, try again"})
		return
	}
	log.Printf("order %s: %s for %s", o.ID, o.Dish, o.Customer)
	say(w, 201, o)
}

func list(w http.ResponseWriter, r *http.Request) {
	rows, err := db.QueryContext(r.Context(), "SELECT id, customer, dish_id, dish, icon, price_cents, state, courier, placed_at, changed_at FROM orders ORDER BY placed_at DESC LIMIT 60")
	all := []order{}
	if err == nil {
		defer rows.Close()
		for rows.Next() {
			var o order
			if err = rows.Scan(&o.ID, &o.Customer, &o.DishID, &o.Dish, &o.Icon, &o.PriceCents, &o.State, &o.Courier, &o.PlacedAt, &o.ChangedAt); err != nil {
				break
			}
			all = append(all, o)
		}
		err = errors.Join(err, rows.Err())
	}
	if err != nil {
		log.Print(err)
		say(w, 503, map[string]string{"error": "the orders cannot be read now"})
		return
	}
	say(w, 200, all)
}

func say(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func main() {
	user, where, _ := strings.Cut(os.Getenv("MYSQL"), "@")
	host, name, _ := strings.Cut(where, "/")
	var err error
	if db, err = sql.Open("mysql", user+"@tcp("+host+")/"+name+"?charset=utf8mb4"); err != nil {
		log.Fatal(err)
	}
	db.SetConnMaxLifetime(time.Minute)
	go func() {
		for {
			log.Printf("RabbitMQ: %v", follow())
			time.Sleep(2 * time.Second)
		}
	}()
	http.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ok := queue != nil
		mu.Unlock()
		if !ok || db.PingContext(r.Context()) != nil {
			say(w, 503, map[string]bool{"ok": false})
			return
		}
		say(w, 200, map[string]bool{"ok": true})
	})
	http.HandleFunc("POST /api/orders", place)
	http.HandleFunc("GET /api/orders", list)
	log.Fatal(http.ListenAndServe(":8000", nil))
}
