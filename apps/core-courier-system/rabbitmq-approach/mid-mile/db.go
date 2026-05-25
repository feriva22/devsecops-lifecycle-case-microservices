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

func validateAndUpdateSorting(ctx context.Context, event *PackageEvent) error {
	_, span := otel.Tracer("mid-mile").Start(ctx, "db.update_sorting",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "UPDATE"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	_, err := db.ExecContext(ctx,
		`UPDATE packages SET status = 'in_transit', destination_hub = $1, transit_km = $2, sorted_time = NOW(), updated_at = NOW()
		 WHERE package_id = $3`,
		event.DestHub, event.TransitKm, event.PackageID,
	)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
