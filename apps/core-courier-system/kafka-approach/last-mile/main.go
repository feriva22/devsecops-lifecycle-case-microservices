package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"syscall"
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
	tracer   = otel.Tracer("last-mile")
	meter    = otel.Meter("last-mile")
	producer sarama.SyncProducer

	// Business metrics (manual instrumentation)
	deliveryDuration  metric.Float64Histogram
	deliveryAttempts  metric.Int64Histogram
	deliverySuccess   metric.Int64Counter
	deliveryFailed    metric.Int64Counter
	activeDeliveries  metric.Int64UpDownCounter
	slaBreaches       metric.Int64Counter
)

type PackageEvent struct {
	PackageID     string  `json:"package_id"`
	Status        string  `json:"status"`
	Weight        float64 `json:"weight_kg"`
	Priority      string  `json:"priority"`
	CourierID     string  `json:"courier_id"`
	PickupTime    string  `json:"pickup_time"`
	OriginHub     string  `json:"origin_hub"`
	DestHub       string  `json:"destination_hub"`
	CorrelationID string  `json:"correlation_id"`
	TransitKm    float64 `json:"transit_km"`
}

type DeliveryResult struct {
	PackageID    string `json:"package_id"`
	Status       string `json:"status"`
	Attempts     int    `json:"attempts"`
	DeliveredAt  string `json:"delivered_at"`
	ReceiverName string `json:"receiver_name"`
	ProofType    string `json:"proof_type"`
}

func initBusinessMetrics() {
	deliveryDuration, _ = meter.Float64Histogram("courier.delivery.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time from arrival at destination to delivery completion"),
	)
	deliveryAttempts, _ = meter.Int64Histogram("courier.delivery.attempts",
		metric.WithDescription("Number of delivery attempts per package"),
	)
	deliverySuccess, _ = meter.Int64Counter("courier.delivery.success",
		metric.WithDescription("Successfully delivered packages"),
	)
	deliveryFailed, _ = meter.Int64Counter("courier.delivery.failed",
		metric.WithDescription("Failed deliveries (returned to hub)"),
	)
	activeDeliveries, _ = meter.Int64UpDownCounter("courier.delivery.active",
		metric.WithDescription("Packages currently out for delivery"),
	)
	slaBreaches, _ = meter.Int64Counter("courier.delivery.sla_breaches",
		metric.WithDescription("Deliveries that breached SLA time"),
	)
}

type consumerHandler struct{}

func (h *consumerHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *consumerHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		h.processMessage(session.Context(), msg)
		session.MarkMessage(msg, "")
	}
	return nil
}

func (h *consumerHandler) processMessage(ctx context.Context, msg *sarama.ConsumerMessage) {
	// Extract trace context from Kafka headers
	propagator := otel.GetTextMapPropagator()
	producerCtx := propagator.Extract(ctx, newConsumerCarrier(msg))

	// Create linked span
	ctx, span := tracer.Start(context.Background(), "package.deliver",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(trace.LinkFromContext(producerCtx)),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.operation", "process"),
			attribute.Int64("messaging.kafka.message.offset", msg.Offset),
		),
	)
	defer span.End()

	var event PackageEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to unmarshal event")
		return
	}

	span.SetAttributes(
		attribute.String("courier.package_id", event.PackageID),
		attribute.String("courier.priority", event.Priority),
		attribute.String("courier.destination_hub", event.DestHub),
		attribute.String("courier.correlation_id", event.CorrelationID),
	)

	activeDeliveries.Add(ctx, 1)
	defer activeDeliveries.Add(ctx, -1)

	// Attempt delivery (with retries)
	result := attemptDelivery(ctx, event)

	attrs := metric.WithAttributes(
		attribute.String("courier.destination_hub", event.DestHub),
		attribute.String("courier.priority", event.Priority),
	)

	deliveryAttempts.Record(ctx, int64(result.Attempts), attrs)

	// Validate status and update DB
	if err := validateAndUpdateDelivery(ctx, event, result); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "db validation failed")
		return
	}

	if result.Status == "delivered" {
		deliverySuccess.Add(ctx, 1, attrs)
		span.SetAttributes(
			attribute.String("courier.delivery.status", "delivered"),
			attribute.Int("courier.delivery.attempts", result.Attempts),
			attribute.String("courier.delivery.proof_type", result.ProofType),
		)
		span.SetStatus(codes.Ok, "")

		// Check SLA breach
		if err := checkSLA(ctx, event, result); err != nil {
			span.AddEvent("sla_breached", trace.WithAttributes(
				attribute.String("courier.sla.reason", err.Error()),
			))
		}

		// Publish delivery completed event
		publishDeliveryEvent(ctx, "package.delivered", result)
	} else {
		deliveryFailed.Add(ctx, 1, attrs)
		span.SetAttributes(
			attribute.String("courier.delivery.status", "failed"),
			attribute.Int("courier.delivery.attempts", result.Attempts),
		)
		span.SetStatus(codes.Error, "delivery failed after max attempts")

		// Publish to DLQ / return-to-hub topic
		publishDeliveryEvent(ctx, "package.delivery_failed", result)
	}
}

func attemptDelivery(ctx context.Context, event PackageEvent) DeliveryResult {
	maxAttempts := 3
	var lastErr error

	start := time.Now()

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		_, span := tracer.Start(ctx, fmt.Sprintf("delivery.attempt_%d", attempt),
			trace.WithAttributes(
				attribute.String("courier.package_id", event.PackageID),
				attribute.Int("courier.delivery.attempt_number", attempt),
			),
		)

		// Simulate delivery attempt
		time.Sleep(time.Duration(100+rand.Intn(300)) * time.Millisecond)

		// 80% success rate on first attempt, increases with retries
		successRate := 0.8 + float64(attempt-1)*0.1
		if rand.Float64() < successRate {
			span.SetStatus(codes.Ok, "")
			span.SetAttributes(attribute.String("courier.delivery.result", "success"))
			span.End()

			duration := time.Since(start).Seconds()
			deliveryDuration.Record(ctx, duration, metric.WithAttributes(
				attribute.String("courier.priority", event.Priority),
			))

			return DeliveryResult{
				PackageID:    event.PackageID,
				Status:       "delivered",
				Attempts:     attempt,
				DeliveredAt:  time.Now().UTC().Format(time.RFC3339),
				ReceiverName: "Recipient",
				ProofType:    "signature",
			}
		}

		lastErr = fmt.Errorf("recipient not available (attempt %d)", attempt)
		span.RecordError(lastErr)
		span.SetStatus(codes.Error, lastErr.Error())
		span.SetAttributes(attribute.String("courier.delivery.result", "failed"))
		span.End()

		// Wait before retry
		if attempt < maxAttempts {
			time.Sleep(time.Duration(50*attempt) * time.Millisecond)
		}
	}

	duration := time.Since(start).Seconds()
	deliveryDuration.Record(ctx, duration, metric.WithAttributes(
		attribute.String("courier.priority", event.Priority),
	))

	return DeliveryResult{
		PackageID: event.PackageID,
		Status:    "failed",
		Attempts:  maxAttempts,
	}
}

func checkSLA(ctx context.Context, event PackageEvent, result DeliveryResult) error {
	_, span := tracer.Start(ctx, "delivery.check_sla",
		trace.WithAttributes(
			attribute.String("courier.package_id", event.PackageID),
			attribute.String("courier.priority", event.Priority),
		),
	)
	defer span.End()

	pickupTime, err := time.Parse(time.RFC3339, event.PickupTime)
	if err != nil {
		return nil
	}

	deliveredAt, err := time.Parse(time.RFC3339, result.DeliveredAt)
	if err != nil {
		return nil
	}

	elapsed := deliveredAt.Sub(pickupTime)

	// SLA: express = 24h, regular = 72h
	var slaLimit time.Duration
	switch event.Priority {
	case "express":
		slaLimit = 24 * time.Hour
	default:
		slaLimit = 72 * time.Hour
	}

	span.SetAttributes(
		attribute.Float64("courier.sla.elapsed_hours", elapsed.Hours()),
		attribute.Float64("courier.sla.limit_hours", slaLimit.Hours()),
	)

	if elapsed > slaLimit {
		slaBreaches.Add(ctx, 1, metric.WithAttributes(
			attribute.String("courier.priority", event.Priority),
			attribute.String("courier.destination_hub", event.DestHub),
		))
		return fmt.Errorf("SLA breached: %.1fh elapsed, limit %.1fh", elapsed.Hours(), slaLimit.Hours())
	}

	return nil
}

func publishDeliveryEvent(ctx context.Context, topic string, result DeliveryResult) {
	_, span := tracer.Start(ctx, fmt.Sprintf("%s publish", topic),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.operation", "publish"),
			attribute.String("courier.package_id", result.PackageID),
		),
	)
	defer span.End()

	payload, _ := json.Marshal(result)
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(result.PackageID),
		Value: sarama.ByteEncoder(payload),
	}

	otel.GetTextMapPropagator().Inject(ctx, newProducerCarrier(msg))

	if _, _, err := producer.SendMessage(msg); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"status":"healthy"}`))
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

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

	brokers := os.Getenv("KAFKA_BROKERS")

	// Init Kafka producer
	prodConfig := sarama.NewConfig()
	prodConfig.Producer.Return.Successes = true
	prodConfig.Producer.RequiredAcks = sarama.WaitForAll
	producer, err = sarama.NewSyncProducer([]string{brokers}, prodConfig)
	if err != nil {
		log.Fatalf("failed to create kafka producer: %v", err)
	}
	defer producer.Close()

	// Init Kafka consumer group
	consConfig := sarama.NewConfig()
	consConfig.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRoundRobin()}
	consConfig.Consumer.Offsets.Initial = sarama.OffsetOldest

	group, err := sarama.NewConsumerGroup([]string{brokers}, "last-mile-group", consConfig)
	if err != nil {
		log.Fatalf("failed to create consumer group: %v", err)
	}
	defer group.Close()

	// Start consumer
	handler := &consumerHandler{}
	go func() {
		for {
			if err := group.Consume(ctx, []string{"package.in_transit"}, handler); err != nil {
				log.Printf("consumer error: %v", err)
				time.Sleep(time.Second)
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()

	// Health endpoint
	r := chi.NewRouter()
	r.Use(otelchi.Middleware("last-mile"))
	r.Get("/health", handleHealth)

	port := os.Getenv("SERVICE_PORT")
	log.Printf("last-mile service starting on :%s", port)

	go http.ListenAndServe(":"+port, r)

	// Wait for shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	cancel()
}
