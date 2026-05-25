package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var db *pgxpool.Pool

func initDB(ctx context.Context) error {
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return fmt.Errorf("unable to connect to database: %w", err)
	}
	db = pool
	return db.Ping(ctx)
}

func insertPackage(ctx context.Context, req PickupRequest, correlationID string) error {
	ctx, span := tracer.Start(ctx, "db.insert_package",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "INSERT"),
			attribute.String("courier.package_id", req.PackageID),
		),
	)
	defer span.End()

	_, err := db.Exec(ctx, `
		INSERT INTO packages (package_id, sender_address, weight_kg, priority, courier_id, status, origin_hub, pickup_time, correlation_id, updated_at)
		VALUES ($1, $2, $3, $4, $5, 'picked_up', 'hub-jakarta-01', $6, $7, NOW())
		ON CONFLICT (package_id) DO UPDATE SET
			status = 'picked_up',
			pickup_time = $6,
			updated_at = NOW()
	`, req.PackageID, req.SenderAddr, req.Weight, req.Priority, req.CourierID, time.Now().UTC(), correlationID)

	return err
}
