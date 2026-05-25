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

func validateAndUpdateSorting(ctx context.Context, event *PackageEvent) error {
	ctx, span := tracer.Start(ctx, "db.validate_and_update_sorting",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "UPDATE"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	// Validate current status is 'picked_up'
	var currentStatus string
	err := db.QueryRow(ctx, "SELECT status FROM packages WHERE package_id = $1", event.PackageID).Scan(&currentStatus)
	if err != nil {
		span.SetStatus(codes.Error, "package not found")
		return fmt.Errorf("package %s not found: %w", event.PackageID, err)
	}

	if currentStatus != "picked_up" {
		span.SetStatus(codes.Error, "invalid status transition")
		return fmt.Errorf("invalid status transition: expected 'picked_up', got '%s'", currentStatus)
	}

	// Update to in_transit
	_, err = db.Exec(ctx, `
		UPDATE packages SET
			status = 'in_transit',
			destination_hub = $2,
			transit_km = $3,
			sorted_time = $4,
			updated_at = NOW()
		WHERE package_id = $1
	`, event.PackageID, event.DestHub, event.TransitKm, time.Now().UTC())

	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
