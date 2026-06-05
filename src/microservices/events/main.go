package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"github.com/cinemaabyss/pkg/envconfig"
)

const (
	topicMovieEvents   = "movie-events"
	topicUserEvents    = "user-events"
	topicPaymentEvents = "payment-events"

	consumerGroupMovie   = "events-service-movie"
	consumerGroupUser    = "events-service-user"
	consumerGroupPayment = "events-service-payment"

	eventTypeMovie   = "movie"
	eventTypeUser    = "user"
	eventTypePayment = "payment"

	routeHealth  = "/api/events/health"
	routeMovie   = "/api/events/movie"
	routeUser    = "/api/events/user"
	routePayment = "/api/events/payment"

	statusSuccess = "success"
)

type Config struct {
	Port         string `env:"PORT"           default:"8082"`
	KafkaBrokers string `env:"KAFKA_BROKERS"  default:"localhost:9092"`
}

type EventResponse struct {
	Status    string      `json:"status"`
	Partition int         `json:"partition"`
	Offset    int64       `json:"offset"`
	Event     EventDetail `json:"event"`
}

type EventDetail struct {
	ID        string      `json:"id"`
	Type      string      `json:"type"`
	Timestamp string      `json:"timestamp"`
	Payload   interface{} `json:"payload"`
}

func main() {
	var cfg Config
	envconfig.Load(&cfg)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	movieWriter := newWriter(cfg.KafkaBrokers, topicMovieEvents)
	userWriter := newWriter(cfg.KafkaBrokers, topicUserEvents)
	paymentWriter := newWriter(cfg.KafkaBrokers, topicPaymentEvents)

	go consume(ctx, cfg.KafkaBrokers, topicMovieEvents, consumerGroupMovie)
	go consume(ctx, cfg.KafkaBrokers, topicUserEvents, consumerGroupUser)
	go consume(ctx, cfg.KafkaBrokers, topicPaymentEvents, consumerGroupPayment)

	mux := http.NewServeMux()
	mux.HandleFunc(routeHealth, healthHandler)
	mux.HandleFunc(routeMovie, publishHandler(movieWriter, eventTypeMovie))
	mux.HandleFunc(routeUser, publishHandler(userWriter, eventTypeUser))
	mux.HandleFunc(routePayment, publishHandler(paymentWriter, eventTypePayment))

	srv := &http.Server{Addr: ":" + cfg.Port, Handler: mux}

	go func() {
		log.Printf("Events service starting on :%s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	srv.Shutdown(shutdownCtx)
	movieWriter.Close()
	userWriter.Close()
	paymentWriter.Close()

	log.Println("Shutdown complete")
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"status": true})
}

func publishHandler(writer *kafka.Writer, eventType string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}

		var payload map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, `{"error":"invalid JSON"}`, http.StatusBadRequest)
			return
		}

		event := EventDetail{
			ID:        uuid.New().String(),
			Type:      eventType,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
			Payload:   payload,
		}

		value, _ := json.Marshal(event)

		msg := kafka.Message{
			Key:   []byte(event.ID),
			Value: value,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := writer.WriteMessages(ctx, msg); err != nil {
			log.Printf("Failed to publish to Kafka: %v", err)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, `{"error":"failed to publish event: %s"}`, err.Error())
			return
		}

		log.Printf("[producer] Published %s event: %s", eventType, event.ID)

		resp := EventResponse{
			Status:    statusSuccess,
			Partition: 0,
			Offset:    0,
			Event:     event,
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(resp)
	}
}

func newWriter(brokers, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(strings.Split(brokers, ",")...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		BatchTimeout: 10 * time.Millisecond,
	}
}

func consume(ctx context.Context, brokers, topic, groupID string) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  strings.Split(brokers, ","),
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer reader.Close()

	log.Printf("[consumer] Listening on topic: %s", topic)

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("[consumer] Stopped for topic: %s", topic)
				return
			}
			log.Printf("[consumer] Error reading from %s: %v", topic, err)
			time.Sleep(time.Second)
			continue
		}
		log.Printf("[consumer] [%s] partition=%d offset=%d key=%s value=%s",
			topic, msg.Partition, msg.Offset, string(msg.Key), string(msg.Value))
	}
}
