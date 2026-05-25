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

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/go-chi/chi/v5"
	"github.com/riandyrn/otelchi"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var (
	tracer  = otel.Tracer("last-mile")
	meter   = otel.Meter("last-mile")
	amqpCh  *amqp.Channel

	deliveryDuration metric.Float64Histogram
	deliveryAttempts metric.Int64Histogram
	deliverySuccess  metric.Int64Counter
	deliveryFailed   metric.Int64Counter
	activeDeliveries metric.Int64UpDownCounter
	slaBreaches      metric.Int64Counter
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

func processMessage(ctx context.Context, delivery amqp.Delivery) {
	propagator := otel.GetTextMapPropagator()
	headers := make(propagation.MapCarrier)
	for k, v := range delivery.Headers {
		if s, ok := v.(string); ok {
			headers[k] = s
		}
	}
	producerCtx := propagator.Extract(ctx, headers)

	ctx, span := tracer.Start(context.Background(), "package.deliver",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithLinks(trace.LinkFromContext(producerCtx)),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", "courier.events"),
			attribute.String("messaging.rabbitmq.routing_key", delivery.RoutingKey),
			attribute.String("messaging.operation", "process"),
		),
	)
	defer span.End()

	var event PackageEvent
	if err := json.Unmarshal(delivery.Body, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to unmarshal event")
		delivery.Nack(false, false)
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

	result := attemptDelivery(ctx, event)

	attrs := metric.WithAttributes(
		attribute.String("courier.destination_hub", event.DestHub),
		attribute.String("courier.priority", event.Priority),
	)

	deliveryAttempts.Record(ctx, int64(result.Attempts), attrs)

	if err := validateAndUpdateDelivery(ctx, event, result); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "db validation failed")
		delivery.Nack(false, true)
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

		if err := checkSLA(ctx, event, result); err != nil {
			span.AddEvent("sla_breached", trace.WithAttributes(
				attribute.String("courier.sla.reason", err.Error()),
			))
		}

		publishDeliveryEvent(ctx, "package.delivered", result)
	} else {
		deliveryFailed.Add(ctx, 1, attrs)
		span.SetAttributes(
			attribute.String("courier.delivery.status", "failed"),
			attribute.Int("courier.delivery.attempts", result.Attempts),
		)
		span.SetStatus(codes.Error, "delivery failed after max attempts")

		publishDeliveryEvent(ctx, "package.delivery_failed", result)
	}

	delivery.Ack(false)
}

func attemptDelivery(ctx context.Context, event PackageEvent) DeliveryResult {
	maxAttempts := 3
	start := time.Now()

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		_, span := tracer.Start(ctx, fmt.Sprintf("delivery.attempt_%d", attempt),
			trace.WithAttributes(
				attribute.String("courier.package_id", event.PackageID),
				attribute.Int("courier.delivery.attempt_number", attempt),
			),
		)

		time.Sleep(time.Duration(100+rand.Intn(300)) * time.Millisecond)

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

		err := fmt.Errorf("recipient not available (attempt %d)", attempt)
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(attribute.String("courier.delivery.result", "failed"))
		span.End()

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

func publishDeliveryEvent(ctx context.Context, routingKey string, result DeliveryResult) {
	_, span := tracer.Start(ctx, fmt.Sprintf("%s publish", routingKey),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", "courier.events"),
			attribute.String("messaging.rabbitmq.routing_key", routingKey),
			attribute.String("messaging.operation", "publish"),
			attribute.String("courier.package_id", result.PackageID),
		),
	)
	defer span.End()

	payload, _ := json.Marshal(result)

	hdrs := amqp.Table{}
	propagator := otel.GetTextMapPropagator()
	propagator.Inject(ctx, newAMQPCarrier(hdrs))

	if err := amqpCh.PublishWithContext(ctx,
		"courier.events",
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         payload,
			Headers:      hdrs,
			DeliveryMode: amqp.Persistent,
			MessageId:    result.PackageID,
			Timestamp:    time.Now(),
		},
	); err != nil {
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

	if err := initDB(ctx); err != nil {
		log.Fatalf("failed to init database: %v", err)
	}
	defer db.Close()

	// Connect to RabbitMQ
	amqpURL := os.Getenv("RABBITMQ_URL")
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		log.Fatalf("failed to connect to rabbitmq: %v", err)
	}
	defer conn.Close()

	amqpCh, err = conn.Channel()
	if err != nil {
		log.Fatalf("failed to open channel: %v", err)
	}
	defer amqpCh.Close()

	// Declare exchange, queue, and DLX
	err = amqpCh.ExchangeDeclare("courier.events", "topic", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to declare exchange: %v", err)
	}

	err = amqpCh.ExchangeDeclare("courier.dlx", "topic", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to declare DLX: %v", err)
	}

	q, err := amqpCh.QueueDeclare("last-mile-queue", true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "courier.dlx",
		"x-dead-letter-routing-key": "last-mile.failed",
	})
	if err != nil {
		log.Fatalf("failed to declare queue: %v", err)
	}

	err = amqpCh.QueueBind(q.Name, "package.in_transit", "courier.events", false, nil)
	if err != nil {
		log.Fatalf("failed to bind queue: %v", err)
	}

	// Declare queues for downstream events (delivered + failed)
	deliveredQ, err := amqpCh.QueueDeclare("delivered-queue", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to declare delivered queue: %v", err)
	}
	err = amqpCh.QueueBind(deliveredQ.Name, "package.delivered", "courier.events", false, nil)
	if err != nil {
		log.Fatalf("failed to bind delivered queue: %v", err)
	}

	failedQ, err := amqpCh.QueueDeclare("delivery-failed-queue", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to declare delivery-failed queue: %v", err)
	}
	err = amqpCh.QueueBind(failedQ.Name, "package.delivery_failed", "courier.events", false, nil)
	if err != nil {
		log.Fatalf("failed to bind delivery-failed queue: %v", err)
	}

	err = amqpCh.Qos(5, 0, false)
	if err != nil {
		log.Fatalf("failed to set qos: %v", err)
	}

	msgs, err := amqpCh.Consume(q.Name, "last-mile-consumer", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to start consuming: %v", err)
	}

	go func() {
		for msg := range msgs {
			processMessage(ctx, msg)
		}
	}()

	// Health endpoint
	r := chi.NewRouter()
	r.Use(otelchi.Middleware("last-mile"))
	r.Get("/health", handleHealth)

	port := os.Getenv("SERVICE_PORT")
	log.Printf("last-mile service starting on :%s", port)

	go http.ListenAndServe(":"+port, r)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	cancel()
}
