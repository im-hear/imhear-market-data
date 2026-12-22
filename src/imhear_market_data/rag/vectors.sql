CREATE TABLE rag_vectors (
 document_id text NOT NULL,
 revision integer NOT NULL,
 chunk_version integer NOT NULL,
 ordinal integer NOT NULL,
 model_version text NOT NULL,
 embedding vector(1024) NOT NULL,
 indexed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY (document_id,revision,chunk_version,ordinal,model_version),
 FOREIGN KEY (document_id,revision,chunk_version,ordinal)
 REFERENCES rag_chunks(document_id,revision,chunk_version,ordinal) ON DELETE CASCADE
);
CREATE INDEX rag_cosine ON rag_vectors USING hnsw (embedding vector_cosine_ops);
CREATE VIEW rag_search AS
 SELECT d.document_id,d.revision,d.chunk_version,d.source,d.symbol,d.url,d.license,
        d.published_date,d.published_at,d.collected_at,d.prepared_at,
        c.ordinal,c.start_pos,c.end_pos,c.content,v.model_version,v.indexed_at,v.embedding
 FROM rag_documents d
 JOIN rag_chunks c USING (document_id,revision,chunk_version)
 JOIN rag_vectors v USING (document_id,revision,chunk_version,ordinal)
 WHERE NOT d.deleted;
