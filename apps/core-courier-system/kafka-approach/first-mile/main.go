package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/go-chi/chi/v5"
	"github.com/riandyrn/otelchi"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

var (
	tracer   = otel.Tracer("first-mile")
	meter    = otel.Meter("first-mile")
	producer sarama.SyncProducer

	// Business metrics (manual instrumentation)
	pickupDuration   metric.Float64Histogram
	packageWeight    metric.Float64Histogram
	pickupCounter    metric.Int64Counter
	pickupFailures   metric.Int64Counter
	activePickups    metric.Int64UpDownCounter
)

type PickupRequest struct {
	PackageID   string  `json:"package_id"`
	SenderAddr  string  `json:"sender_address"`
	Weight      float64 `json:"weight_kg"`
	Priority    string  `json:"priority"`
	CourierID   string  `json:"courier_id"`
}

type PackageEvent struct {
	PackageID     string  `json:"package_id"`
	Status        string  `json:"status"`
	Weight        float64 `json:"weight_kg"`
	Priority      string  `json:"priority"`
	CourierID     string  `json:"courier_id"`
	PickupTime    string  `json:"pickup_time"`
	OriginHub     string  `json:"origin_hub"`
	CorrelationID string  `json:"correlation_id"`
}

func initBusinessMetrics() {
	pickupDuration, _ = meter.Float64Histogram("courier.pickup.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time taken to complete a package pickup"),
	)
	packageWeight, _ = meter.Float64Histogram("courier.package.weight",
		metric.WithUnit("kg"),
		metric.WithDescription("Weight of picked up packages"),
	)
	pickupCounter, _ = meter.Int64Counter("courier.pickup.total",
		metric.WithDescription("Total number of pickup attempts"),
	)
	pickupFailures, _ = meter.Int64Counter("courier.pickup.failures",
		metric.WithDescription("Total number of failed pickups"),
	)
	activePickups, _ = meter.Int64UpDownCounter("courier.pickup.active",
		metric.WithDescription("Currently active pickup operations"),
	)
}

func handlePickup(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req PickupRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}

	// Manual span: business operation
	ctx, span := tracer.Start(ctx, "pickup.process",
		trace.WithAttributes(
			attribute.String("courier.package_id", req.PackageID),
			attribute.String("courier.priority", req.Priority),
			attribute.Float64("courier.package.weight_kg", req.Weight),
			attribute.String("courier.courier_id", req.CourierID),
		),
	)
	defer span.End()

	activePickups.Add(ctx, 1)
	defer activePickups.Add(ctx, -1)

	start := time.Now()
	attrs := metric.WithAttributes(
		attribute.String("courier.priority", req.Priority),
		attribute.String("courier.origin_hub", "hub-jakarta-01"),
	)

	// Simulate pickup validation
	if err := validatePickup(ctx, req); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "pickup validation failed")
		pickupFailures.Add(ctx, 1, attrs)
		pickupCounter.Add(ctx, 1, attrs)
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	// Simulate pickup processing time
	time.Sleep(time.Duration(50+rand.Intn(200)) * time.Millisecond)

	// Record business metrics
	duration := time.Since(start).Seconds()
	pickupDuration.Record(ctx, duration, attrs)
	packageWeight.Record(ctx, req.Weight, attrs)
	pickupCounter.Add(ctx, 1, attrs)

	// Persist to database
	if err := insertPackage(ctx, req, span.SpanContext().TraceID().String()); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to persist package")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	// Publish event to Kafka for mid-mile
	event := PackageEvent{
		PackageID:     req.PackageID,
		Status:        "picked_up",
		Weight:        req.Weight,
		Priority:      req.Priority,
		CourierID:     req.CourierID,
		PickupTime:    time.Now().UTC().Format(time.RFC3339),
		OriginHub:     "hub-jakarta-01",
		CorrelationID: span.SpanContext().TraceID().String(),
	}

	if err := publishEvent(ctx, "package.picked_up", event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to publish event")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	span.SetStatus(codes.Ok, "")
	span.SetAttributes(attribute.String("courier.status", "picked_up"))

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{
		"status":     "picked_up",
		"package_id": req.PackageID,
		"trace_id":   span.SpanContext().TraceID().String(),
	})
}

func validatePickup(ctx context.Context, req PickupRequest) error {
	_, span := tracer.Start(ctx, "pickup.validate",
		trace.WithAttributes(
			attribute.String("courier.package_id", req.PackageID),
		),
	)
	defer span.End()

	if req.Weight > 50 {
		return fmt.Errorf("package exceeds maximum weight: %.2f kg", req.Weight)
	}
	if req.PackageID == "" {
		return fmt.Errorf("package_id is required")
	}

	time.Sleep(time.Duration(10+rand.Intn(30)) * time.Millisecond)
	return nil
}

func publishEvent(ctx context.Context, topic string, event PackageEvent) error {
	_, span := tracer.Start(ctx, fmt.Sprintf("%s publish", topic),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.operation", "publish"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	payload, _ := json.Marshal(event)
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(event.PackageID),
		Value: sarama.ByteEncoder(payload),
	}

	// Inject trace context into Kafka headers
	otel.GetTextMapPropagator().Inject(ctx, newProducerCarrier(msg))

	_, _, err := producer.SendMessage(msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"healthy"}`))
}

func main() {
	ctx := context.Background()

	shutdown, err := initOtel(ctx)
	if err != nil {
		log.Fatalf("failed to init otel: %v", err)
	}
	defer shutdown()

	initBusinessMetrics()

	// Init database
	if err := initDB(ctx); err != nil {
		log.Fatalf("failed to init database: %v", err)
	}
	defer db.Close()

	// Init Kafka producer
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3

	brokers := os.Getenv("KAFKA_BROKERS")
	producer, err = sarama.NewSyncProducer([]string{brokers}, config)
	if err != nil {
		log.Fatalf("failed to create kafka producer: %v", err)
	}
	defer producer.Close()

	// Auto-instrumented HTTP server (chi + otelchi)
	r := chi.NewRouter()
	r.Use(otelchi.Middleware("first-mile"))
	r.Post("/pickup", handlePickup)
	r.Get("/health", handleHealth)

	port := os.Getenv("SERVICE_PORT")
	log.Printf("first-mile service starting on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, r))
}
