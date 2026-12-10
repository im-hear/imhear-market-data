CREATE TABLE IF NOT EXISTS naver_news_documents (
  document_id CHAR(64) PRIMARY KEY,
  original_url VARCHAR(2048) NOT NULL,
  fingerprint CHAR(64) NOT NULL,
  revision INT NOT NULL,
  published_at DATETIME(6) NOT NULL,
  first_collected_at DATETIME(6) NOT NULL,
  last_collected_at DATETIME(6) NOT NULL,
  payload JSON NOT NULL,
  INDEX naver_news_date (published_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS naver_news_symbols (
  document_id CHAR(64) NOT NULL,
  symbol CHAR(6) NOT NULL,
  query_hash CHAR(64) NOT NULL,
  search_query VARCHAR(200) NOT NULL,
  PRIMARY KEY (document_id, symbol, query_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS naver_news_outbox (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  event_id VARCHAR(160) NOT NULL UNIQUE,
  partition_key CHAR(6) NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NOT NULL,
  published_at DATETIME(6) NULL,
  INDEX naver_news_pending (published_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS naver_news_checkpoints (
  job_key CHAR(64) PRIMARY KEY,
  symbol CHAR(6) NOT NULL,
  search_query VARCHAR(200) NOT NULL,
  scanned_since DATETIME(6) NOT NULL,
  observed_through DATETIME(6) NULL,
  completed_at DATETIME(6) NULL,
  last_attempt_at DATETIME(6) NOT NULL,
  coverage VARCHAR(32) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS naver_news_budget (
  app_hash CHAR(64) NOT NULL,
  request_day DATE NOT NULL,
  calls INT NOT NULL,
  PRIMARY KEY (app_hash, request_day)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
