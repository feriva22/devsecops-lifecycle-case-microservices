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

func validateAndUpdateDelivery(ctx context.Context, event PackageEvent, result DeliveryResult) error {
	_, span := otel.Tracer("last-mile").Start(ctx, "db.update_delivery",
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.operation", "UPDATE"),
			attribute.String("courier.package_id", event.PackageID),
		),
	)
	defer span.End()

	var err error
	if result.Status == "delivered" {
		_, err = db.ExecContext(ctx,
			`UPDATE packages SET status = 'delivered', delivered_time = NOW(), delivery_attempts = $1,
			 receiver_name = $2, proof_type = $3, updated_at = NOW()
			 WHERE package_id = $4`,
			result.Attempts, result.ReceiverName, result.ProofType, event.PackageID,
		)
	} else {
		_, err = db.ExecContext(ctx,
			`UPDATE packages SET status = 'delivery_failed', delivery_attempts = $1, updated_at = NOW()
			 WHERE package_id = $2`,
			result.Attempts, event.PackageID,
		)
	}

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}
