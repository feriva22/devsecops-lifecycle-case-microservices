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
	tracer  = otel.Tracer("mid-mile")
	meter   = otel.Meter("mid-mile")
	amqpCh  *amqp.Channel

	sortingDuration   metric.Float64Histogram
	transitDistance   metric.Float64Histogram
	hubThroughput     metric.Int64Counter
	sortingErrors     metric.Int64Counter
	packagesInTransit metric.Int64UpDownCounter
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

func initBusinessMetrics() {
	sortingDuration, _ = meter.Float64Histogram("courier.sorting.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Time to sort a package at hub"),
	)
	transitDistance, _ = meter.Float64Histogram("courier.transit.distance",
		metric.WithUnit("km"),
		metric.WithDescription("Distance between origin and destination hub"),
	)
	hubThroughput, _ = meter.Int64Counter("courier.hub.throughput",
		metric.WithDescription("Total packages processed through hub"),
	)
	sortingErrors, _ = meter.Int64Counter("courier.sorting.errors",
		metric.WithDescription("Packages that failed sorting"),
	)
	packagesInTransit, _ = meter.Int64UpDownCounter("courier.packages.in_transit",
		metric.WithDescription("Packages currently in transit between hubs"),
	)
}

func processMessage(ctx context.Context, delivery amqp.Delivery) {
	// Extract trace context from AMQP headers
	propagator := otel.GetTextMapPropagator()
	headers := make(propagation.MapCarrier)
	for k, v := range delivery.Headers {
		if s, ok := v.(string); ok {
			headers[k] = s
		}
	}
	producerCtx := propagator.Extract(ctx, headers)

	ctx, span := tracer.Start(context.Background(), "package.sort_and_transit",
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
		attribute.String("courier.origin_hub", event.OriginHub),
	)

	if err := sortPackage(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "sorting failed")
		sortingErrors.Add(ctx, 1, metric.WithAttributes(
			attribute.String("courier.origin_hub", event.OriginHub),
		))
		delivery.Nack(false, false)
		return
	}

	if err := assignTransit(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "transit assignment failed")
		delivery.Nack(false, false)
		return
	}

	if err := validateAndUpdateSorting(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "db validation failed")
		delivery.Nack(false, false)
		return
	}

	event.Status = "in_transit"
	if err := publishEvent(ctx, "package.in_transit", event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to publish transit event")
		delivery.Nack(false, true)
		return
	}

	delivery.Ack(false)
	span.SetStatus(codes.Ok, "")
	hubThroughput.Add(ctx, 1, metric.WithAttributes(
		attribute.String("courier.origin_hub", event.OriginHub),
		attribute.String("courier.destination_hub", event.DestHub),
		attribute.String("courier.priority", event.Priority),
	))
}

func sortPackage(ctx context.Context, event *PackageEvent) error {
	ctx, span := tracer.Start(ctx, "package.sort",
		trace.WithAttributes(
			attribute.String("courier.package_id", event.PackageID),
			attribute.Float64("courier.package.weight_kg", event.Weight),
			attribute.String("courier.origin_hub", event.OriginHub),
		),
	)
	defer span.End()

	start := time.Now()
	time.Sleep(time.Duration(30+rand.Intn(100)) * time.Millisecond)

	hubs := []string{"hub-surabaya-01", "hub-bandung-01", "hub-semarang-01"}
	event.DestHub = hubs[rand.Intn(len(hubs))]

	span.SetAttributes(attribute.String("courier.destination_hub", event.DestHub))
	sortingDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
		attribute.String("courier.origin_hub", event.OriginHub),
		attribute.String("courier.priority", event.Priority),
	))
	return nil
}

func assignTransit(ctx context.Context, event *PackageEvent) error {
	_, span := tracer.Start(ctx, "package.assign_transit",
		trace.WithAttributes(
			attribute.String("courier.package_id", event.PackageID),
			attribute.String("courier.origin_hub", event.OriginHub),
			attribute.String("courier.destination_hub", event.DestHub),
		),
	)
	defer span.End()

	distance := 50.0 + rand.Float64()*500.0
	event.TransitKm = distance

	span.SetAttributes(attribute.Float64("courier.transit.distance_km", distance))
	packagesInTransit.Add(ctx, 1)
	transitDistance.Record(ctx, distance, metric.WithAttributes(
		attribute.String("courier.origin_hub", event.OriginHub),
		attribute.String("courier.destination_hub", event.DestHub),
	))

	time.Sleep(time.Duration(20+rand.Intn(50)) * time.Millisecond)
	return nil
}

func publishEvent(ctx context.Context, routingKey string, event PackageEvent) error {
	_, span := tracer.Start(ctx, fmt.Sprintf("%s publish", routingKey),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "rabbitmq"),
			attribute.String("messaging.destination.name", "courier.events"),
			attribute.String("messaging.rabbitmq.routing_key", routingKey),
			attribute.String("messaging.operation", "publish"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	payload, _ := json.Marshal(event)

	hdrs := amqp.Table{}
	propagator := otel.GetTextMapPropagator()
	propagator.Inject(ctx, newAMQPCarrier(hdrs))

	err := amqpCh.PublishWithContext(ctx,
		"courier.events",
		routingKey,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			Body:         payload,
			Headers:      hdrs,
			DeliveryMode: amqp.Persistent,
			MessageId:    event.PackageID,
			Timestamp:    time.Now(),
		},
	)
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

	// Declare exchange and queue
	err = amqpCh.ExchangeDeclare("courier.events", "topic", true, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to declare exchange: %v", err)
	}

	q, err := amqpCh.QueueDeclare("mid-mile-queue", true, false, false, false, amqp.Table{
		"x-dead-letter-exchange":    "courier.dlx",
		"x-dead-letter-routing-key": "mid-mile.failed",
	})
	if err != nil {
		log.Fatalf("failed to declare queue: %v", err)
	}

	err = amqpCh.QueueBind(q.Name, "package.picked_up", "courier.events", false, nil)
	if err != nil {
		log.Fatalf("failed to bind queue: %v", err)
	}

	err = amqpCh.Qos(10, 0, false)
	if err != nil {
		log.Fatalf("failed to set qos: %v", err)
	}

	msgs, err := amqpCh.Consume(q.Name, "mid-mile-consumer", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("failed to start consuming: %v", err)
	}

	// Process messages
	go func() {
		for msg := range msgs {
			processMessage(ctx, msg)
		}
	}()

	// Health endpoint
	r := chi.NewRouter()
	r.Use(otelchi.Middleware("mid-mile"))
	r.Get("/health", handleHealth)

	port := os.Getenv("SERVICE_PORT")
	log.Printf("mid-mile service starting on :%s", port)

	go http.ListenAndServe(":"+port, r)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	cancel()
}
