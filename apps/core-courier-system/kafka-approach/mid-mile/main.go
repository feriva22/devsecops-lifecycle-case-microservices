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
	tracer   = otel.Tracer("mid-mile")
	meter    = otel.Meter("mid-mile")
	producer sarama.SyncProducer

	// Business metrics (manual instrumentation)
	sortingDuration    metric.Float64Histogram
	transitDistance    metric.Float64Histogram
	hubThroughput      metric.Int64Counter
	sortingErrors      metric.Int64Counter
	packagesInTransit  metric.Int64UpDownCounter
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
	// Extract trace context from Kafka headers (auto-instrumentation link)
	propagator := otel.GetTextMapPropagator()
	producerCtx := propagator.Extract(ctx, newConsumerCarrier(msg))

	// Create linked span — new trace linked to producer
	ctx, span := tracer.Start(context.Background(), "package.sort_and_transit",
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
		attribute.String("courier.origin_hub", event.OriginHub),
	)

	// Manual span: sorting operation
	if err := sortPackage(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "sorting failed")
		sortingErrors.Add(ctx, 1, metric.WithAttributes(
			attribute.String("courier.origin_hub", event.OriginHub),
		))
		return
	}

	// Manual span: transit assignment
	if err := assignTransit(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "transit assignment failed")
		return
	}

	// Validate status and update DB
	if err := validateAndUpdateSorting(ctx, &event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "db validation failed")
		return
	}

	// Publish to last-mile topic
	event.Status = "in_transit"
	if err := publishEvent(ctx, "package.in_transit", event); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to publish transit event")
		return
	}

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

	// Simulate sorting logic
	time.Sleep(time.Duration(30+rand.Intn(100)) * time.Millisecond)

	// Assign destination hub based on priority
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

	// Simulate distance calculation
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

	group, err := sarama.NewConsumerGroup([]string{brokers}, "mid-mile-group", consConfig)
	if err != nil {
		log.Fatalf("failed to create consumer group: %v", err)
	}
	defer group.Close()

	// Start consumer in background
	handler := &consumerHandler{}
	go func() {
		for {
			if err := group.Consume(ctx, []string{"package.picked_up"}, handler); err != nil {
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
	r.Use(otelchi.Middleware("mid-mile"))
	r.Get("/health", handleHealth)

	port := os.Getenv("SERVICE_PORT")
	log.Printf("mid-mile service starting on :%s", port)

	go http.ListenAndServe(":"+port, r)

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	cancel()
}
