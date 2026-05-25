package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"

	_ "github.com/lib/pq"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

var db *sql.DB

func initDB(ctx context.Context) error {
	dsn := os.Getenv("DATABASE_URL")
	var err error
	db, err = sql.Open("postgres", dsn)
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	return db.PingContext(ctx)
}

func insertPackage(ctx context.Context, req PickupRequest, correlationID string) error {
	_, span := otel.Tracer("first-mile").Start(ctx, "db.insert_package",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "INSERT"),
			attribute.String("courier.package_id", req.PackageID),
		),
	)
	defer span.End()

	_, err := db.ExecContext(ctx,
		`INSERT INTO packages (package_id, sender_address, weight_kg, priority, courier_id, status, origin_hub, pickup_time, correlation_id)
		 VALUES ($1, $2, $3, $4, $5, 'picked_up', 'hub-jakarta-01', NOW(), $6)`,
		req.PackageID, req.SenderAddr, req.Weight, req.Priority, req.CourierID, correlationID,
	)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
