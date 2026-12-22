CREATE TABLE rag_documents (
 document_id text PRIMARY KEY,
 revision integer NOT NULL CHECK (revision > 0),
 source text NOT NULL,
 symbol varchar(6),
 url text NOT NULL,
 license text NOT NULL,
 published_date date NOT NULL,
 published_at timestamptz,
 collected_at timestamptz NOT NULL,
 prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 chunk_version integer NOT NULL,
 fingerprint text NOT NULL,
 deleted boolean NOT NULL DEFAULT false,
 UNIQUE (document_id, revision, chunk_version)
);
CREATE INDEX rag_symbol ON rag_documents(symbol,published_date);
CREATE TABLE rag_chunks (
 document_id text NOT NULL,
 revision integer NOT NULL,
 chunk_version integer NOT NULL,
 ordinal integer NOT NULL,
 start_pos integer NOT NULL,
 end_pos integer NOT NULL,
 content text NOT NULL CHECK (char_length(content)=end_pos-start_pos),
 PRIMARY KEY(document_id,revision,chunk_version,ordinal),
 FOREIGN KEY(document_id,revision,chunk_version)
 REFERENCES rag_documents(document_id,revision,chunk_version) ON DELETE CASCADE
);
CREATE TABLE rag_outbox (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 partition_key text NOT NULL,
 payload text NOT NULL,
 published_at timestamptz
);
CREATE INDEX rag_pending ON rag_outbox(id) WHERE published_at IS NULL;
