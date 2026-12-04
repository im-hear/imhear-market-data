CREATE TABLE IF NOT EXISTS processing_latest (
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL, payload JSON NULL,
 PRIMARY KEY(dataset,symbol)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS processing_seen (
 event_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 fingerprint CHAR(64) NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS processing_bars (
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL, minute DATETIME(6) NOT NULL, payload JSON NOT NULL,
 PRIMARY KEY(dataset,symbol,minute)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS processing_outbox (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 event_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL, payload JSON NOT NULL, sent_at DATETIME(6) NULL,
 INDEX ix_processing_pending(dataset,sent_at,id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS processing_alert_state (
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL, scope VARCHAR(80) NOT NULL, direction VARCHAR(4) NOT NULL,
 stage INT NOT NULL, event_time DATETIME(6) NOT NULL,
 PRIMARY KEY(dataset,symbol,scope,direction)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS processing_reference (
 dataset VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 symbol CHAR(6) NOT NULL, business_date DATE NOT NULL, reference_date DATE NOT NULL,
 price DECIMAL(12,0) NOT NULL, PRIMARY KEY(dataset,symbol,business_date),
 CHECK(price>0 AND reference_date<business_date)
) ENGINE=InnoDB;
