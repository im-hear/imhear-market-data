CREATE TABLE IF NOT EXISTS dart_disclosures (
  receipt_no CHAR(14) PRIMARY KEY,
  corp_code CHAR(8) NOT NULL,
  stock_code CHAR(6) NULL,
  title VARCHAR(1000) NOT NULL,
  receipt_date DATE NOT NULL,
  fingerprint CHAR(64) NOT NULL,
  revision INT NOT NULL,
  payload JSON NOT NULL,
  first_collected_at DATETIME(6) NOT NULL,
  last_collected_at DATETIME(6) NOT NULL,
  INDEX dart_symbol_date (stock_code, receipt_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS dart_outbox (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  event_id VARCHAR(96) NOT NULL UNIQUE,
  partition_key CHAR(8) NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  published_at DATETIME(6) NULL,
  INDEX dart_pending (published_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS dart_checkpoints (
  job_key VARCHAR(96) PRIMARY KEY,
  scanned_from DATE NOT NULL,
  scanned_through DATE NOT NULL,
  completed_at DATETIME(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS dart_corporations (
  corp_code CHAR(8) PRIMARY KEY,
  stock_code CHAR(6) NULL,
  name VARCHAR(300) NOT NULL,
  modified_on DATE NOT NULL,
  collected_at DATETIME(6) NOT NULL,
  INDEX dart_corporation_symbol (stock_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
