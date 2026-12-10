ALTER TABLE naver_news_documents ALTER COLUMN payload TYPE JSON USING payload::json;
ALTER TABLE naver_news_search_snapshots ALTER COLUMN payload TYPE JSON USING payload::json;
