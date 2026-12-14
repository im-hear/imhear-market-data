CREATE TABLE IF NOT EXISTS naver_news_collector_control (
  app_hash CHAR(64) PRIMARY KEY,
  paused_until TIMESTAMPTZ NULL,
  blocked BOOLEAN NOT NULL DEFAULT FALSE,
  reason VARCHAR(64) NOT NULL
);
ALTER TABLE naver_news_collection_state ADD COLUMN last_window_end TIMESTAMPTZ NULL;
ALTER TABLE naver_news_collection_state ADD COLUMN gap_start TIMESTAMPTZ NULL;
ALTER TABLE naver_news_collection_state ADD COLUMN gap_end TIMESTAMPTZ NULL;
