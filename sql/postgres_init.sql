CREATE TABLE IF NOT EXISTS fact_transactions (
  tx_id SERIAL PRIMARY KEY,
  user_id TEXT,
  amount NUMERIC(18,2),
  country TEXT,
  event_ts TIMESTAMP,
  ingestion_ts TIMESTAMP DEFAULT NOW()
);