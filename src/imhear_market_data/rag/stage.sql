CREATE TABLE rag_vector_stage (
 document_id text NOT NULL,
 revision integer NOT NULL,
 chunk_version integer NOT NULL,
 ordinal integer NOT NULL,
 model_version text NOT NULL,
 embedding vector(1024) NOT NULL,
 PRIMARY KEY (document_id,revision,chunk_version,ordinal,model_version),
 FOREIGN KEY (document_id,revision,chunk_version,ordinal)
 REFERENCES rag_chunks(document_id,revision,chunk_version,ordinal) ON DELETE CASCADE
);
