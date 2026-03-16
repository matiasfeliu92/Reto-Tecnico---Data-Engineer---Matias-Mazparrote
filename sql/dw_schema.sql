CREATE TABLE IF NOT EXISTS dim_users (
    user_id BIGINT PRIMARY KEY,
    country VARCHAR(2),
    account_status VARCHAR(50),
    kyc_level VARCHAR(50),
    risk_score NUMERIC(10,2),
    transaction_limit_daily NUMERIC(18,2)
);

CREATE TABLE IF NOT EXISTS dim_merchants (
    merchant_id BIGINT PRIMARY KEY,
    company_name VARCHAR(255),
    country VARCHAR(2),
    category VARCHAR(100),
    company_size VARCHAR(50),
    merchant_status VARCHAR(50),
    risk_score NUMERIC(10,2)
);

CREATE TABLE IF NOT EXISTS dim_payment_methods (
    payment_method_key BIGSERIAL PRIMARY KEY,
    payment_method VARCHAR(100) NOT NULL,
    payment_provider VARCHAR(100) NOT NULL,
    UNIQUE (payment_method, payment_provider)
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key BIGINT PRIMARY KEY,
    ts TIMESTAMP NOT NULL,
    dt DATE NOT NULL,
    year INT NOT NULL,
    month INT NOT NULL,
    day INT NOT NULL,
    hour INT NOT NULL,
    minute INT NOT NULL,
    day_of_week INT NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id VARCHAR(64) PRIMARY KEY,
    time_key BIGINT REFERENCES dim_time(time_key),
    user_id BIGINT REFERENCES dim_users(user_id),
    merchant_id BIGINT REFERENCES dim_merchants(merchant_id),
    payment_method_key BIGINT REFERENCES dim_payment_methods(payment_method_key),
    amount NUMERIC(18,2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(50) NOT NULL,
    country VARCHAR(2),
    is_international BOOLEAN,
    is_suspicious BOOLEAN NOT NULL DEFAULT FALSE,
    suspicious_reason TEXT,
    response_code VARCHAR(20),
    processing_time_ms INT,
    ingested_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_transactions_time_key ON fact_transactions(time_key);
CREATE INDEX IF NOT EXISTS idx_fact_transactions_user ON fact_transactions(user_id);
CREATE INDEX IF NOT EXISTS idx_fact_transactions_merchant ON fact_transactions(merchant_id);
CREATE INDEX IF NOT EXISTS idx_fact_transactions_status ON fact_transactions(status);
CREATE INDEX IF NOT EXISTS idx_fact_transactions_suspicious ON fact_transactions(is_suspicious);
