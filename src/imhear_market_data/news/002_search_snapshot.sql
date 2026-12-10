CREATE TABLE IF NOT EXISTS naver_news_search_snapshots (
  document_id CHAR(64) NOT NULL,
  symbol CHAR(6) NOT NULL,
  query_hash CHAR(64) NOT NULL,
  collected_at DATETIME(6) NOT NULL,
  payload JSON NOT NULL,
  PRIMARY KEY (document_id, symbol, query_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
