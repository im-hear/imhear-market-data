ALTER TABLE naver_news_collection_state ADD COLUMN last_completed_at TIMESTAMPTZ NULL;
UPDATE naver_news_collection_state SET last_completed_at=last_succeeded_at
WHERE last_succeeded_at IS NOT NULL
AND (last_started_at IS NULL OR last_started_at<=last_succeeded_at);
