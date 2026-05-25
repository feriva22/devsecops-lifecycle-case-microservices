package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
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

func validateAndUpdateDelivery(ctx context.Context, event PackageEvent, result DeliveryResult) error {
	ctx, span := tracer.Start(ctx, "db.validate_and_update_delivery",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "UPDATE"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	// Validate current status is 'in_transit'
	var currentStatus string
	err := db.QueryRow(ctx, "SELECT status FROM packages WHERE package_id = $1", event.PackageID).Scan(&currentStatus)
	if err != nil {
		span.SetStatus(codes.Error, "package not found")
		return fmt.Errorf("package %s not found: %w", event.PackageID, err)
	}

	if currentStatus != "in_transit" {
		span.SetStatus(codes.Error, "invalid status transition")
		return fmt.Errorf("invalid status transition: expected 'in_transit', got '%s'", currentStatus)
	}

	// Update based on delivery result
	if result.Status == "delivered" {
		_, err = db.Exec(ctx, `
			UPDATE packages SET
				status = 'delivered',
				delivery_attempts = $2,
				receiver_name = $3,
				proof_type = $4,
				delivered_time = $5,
				updated_at = NOW()
			WHERE package_id = $1
		`, event.PackageID, result.Attempts, result.ReceiverName, result.ProofType, time.Now().UTC())
	} else {
		_, err = db.Exec(ctx, `
			UPDATE packages SET
				status = 'delivery_failed',
				delivery_attempts = $2,
				updated_at = NOW()
			WHERE package_id = $1
		`, event.PackageID, result.Attempts)
	}

	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
