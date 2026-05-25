CREATE TABLE IF NOT EXISTS packages (
    package_id VARCHAR(100) PRIMARY KEY,
    sender_address TEXT,
    weight_kg DECIMAL(10,2),
    priority VARCHAR(20) NOT NULL,
    courier_id VARCHAR(50),
    status VARCHAR(30) NOT NULL DEFAULT 'created',
    origin_hub VARCHAR(100),
    destination_hub VARCHAR(100),
    transit_km DECIMAL(10,2),
    pickup_time TIMESTAMPTZ,
    sorted_time TIMESTAMPTZ,
    delivered_time TIMESTAMPTZ,
    delivery_attempts INT DEFAULT 0,
    receiver_name VARCHAR(200),
    proof_type VARCHAR(50),
    correlation_id VARCHAR(100),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_packages_status ON packages(status);
CREATE INDEX idx_packages_priority ON packages(priority);
CREATE INDEX idx_packages_correlation ON packages(correlation_id);
