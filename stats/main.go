// Stats: listens to every event and counts in Redis.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
)

var store = redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS")})

func count() error {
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
	if _, err = ch.QueueDeclare("stats", true, false, false, false, nil); err != nil {
		return err
	}
	if err = ch.QueueBind("stats", "order.*", "platter", false, nil); err != nil {
		return err
	}
	events, err := ch.Consume("stats", "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	log.Print("counting")
	for e := range events {
		var o struct {
			Dish       string `json:"dish"`
			PriceCents int64  `json:"price_cents"`
			PlacedAt   int64  `json:"placed_at"`
		}
		if json.Unmarshal(e.Body, &o) == nil {
			_, err := store.TxPipelined(context.Background(), func(p redis.Pipeliner) error {
				p.HIncrBy(context.Background(), "stats", e.RoutingKey, 1)
				if e.RoutingKey == "order.delivered" {
					p.HIncrBy(context.Background(), "stats", "revenue_cents", o.PriceCents)
					p.HIncrBy(context.Background(), "stats", "milliseconds", time.Now().UnixMilli()-o.PlacedAt)
					p.ZIncrBy(context.Background(), "dishes", 1, o.Dish)
				}
				return nil
			})
			if err != nil {
				return err
			}
		}
		if err := e.Ack(false); err != nil {
			return err
		}
	}
	return errors.New("the connection ended")
}

func main() {
	go func() {
		for {
			log.Printf("RabbitMQ: %v", count())
			time.Sleep(2 * time.Second)
		}
	}()
	http.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if store.Ping(r.Context()).Err() != nil {
			w.WriteHeader(503)
		}
	})
	http.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		v, err := store.HGetAll(r.Context(), "stats").Result()
		top, err2 := store.ZRevRangeWithScores(r.Context(), "dishes", 0, 2).Result()
		w.Header().Set("Content-Type", "application/json")
		if errors.Join(err, err2) != nil {
			w.WriteHeader(503)
			w.Write([]byte(`{"error":"no numbers now"}`))
			return
		}
		n := func(k string) int64 { i, _ := json.Number(v[k]).Int64(); return i }
		seconds := 0.0
		if d := n("order.delivered"); d > 0 {
			seconds = float64(n("milliseconds")) / float64(d) / 1000
		}
		dishes := []map[string]any{}
		for _, t := range top {
			dishes = append(dishes, map[string]any{"dish": t.Member, "sold": t.Score})
		}
		json.NewEncoder(w).Encode(map[string]any{"placed": n("order.placed"), "delivered": n("order.delivered"), "revenue_cents": n("revenue_cents"), "seconds": seconds, "top": dishes})
	})
	log.Fatal(http.ListenAndServe(":8000", nil))
}
