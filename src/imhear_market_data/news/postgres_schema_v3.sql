CREATE TABLE naver_news_collection_state (
  job_key CHAR(64) PRIMARY KEY,
  symbol CHAR(6) NOT NULL,
  search_query VARCHAR(200) NOT NULL,
  priority INTEGER NOT NULL CHECK (priority >= 0),
  next_run_at TIMESTAMPTZ NULL,
  last_started_at TIMESTAMPTZ NULL,
  last_succeeded_at TIMESTAMPTZ NULL,
  failures INTEGER NOT NULL DEFAULT 0 CHECK (failures >= 0),
  last_error_code VARCHAR(64) NULL,
  coverage VARCHAR(32) NULL,
  observed INTEGER NOT NULL DEFAULT 0 CHECK (observed >= 0),
  changed INTEGER NOT NULL DEFAULT 0 CHECK (changed >= 0),
  events INTEGER NOT NULL DEFAULT 0 CHECK (events >= 0)
);
CREATE INDEX naver_news_collection_due ON naver_news_collection_state (next_run_at, priority);
