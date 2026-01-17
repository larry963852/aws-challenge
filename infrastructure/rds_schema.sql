-- Esquema para pipeline ETL de ventas
-- Tabla principal con PK en event_id para garantizar idempotencia via upsert

CREATE TABLE IF NOT EXISTS sales_fact (
    event_id VARCHAR(50) PRIMARY KEY,
    event_ts TIMESTAMP NOT NULL,
    customer_id VARCHAR(50),
    product_id VARCHAR(50),
    quantity INT,
    unit_price DECIMAL(10, 2),
    currency VARCHAR(3),
    source_system VARCHAR(20),
    dt DATE,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Tabla staging para cargas incrementales (estrategia: staging + upsert)
CREATE TABLE IF NOT EXISTS staging_sales (
    event_id VARCHAR(50),
    event_ts TIMESTAMP,
    customer_id VARCHAR(50),
    product_id VARCHAR(50),
    quantity INT,
    unit_price DECIMAL(10, 2),
    currency VARCHAR(3),
    source_system VARCHAR(20),
    dt DATE
);

-- Indices para consultas frecuentes
CREATE INDEX IF NOT EXISTS idx_sales_fact_dt ON sales_fact(dt);
CREATE INDEX IF NOT EXISTS idx_sales_fact_customer ON sales_fact(customer_id);
