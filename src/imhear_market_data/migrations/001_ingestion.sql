CREATE TABLE IF NOT EXISTS ingestion_ticks (
 event_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL,
 event_time DATETIME(6) NOT NULL,
 received_at DATETIME(6) NOT NULL,
 price DECIMAL(12,0) NOT NULL,
 volume BIGINT NOT NULL,
 cumulative_volume BIGINT NOT NULL,
 payload JSON NOT NULL,
 stored_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 INDEX ix_ingestion_symbol_time (dataset,symbol,event_time,cumulative_volume),
 CHECK (price > 0 AND volume > 0 AND cumulative_volume >= volume)
) ENGINE=InnoDB;
