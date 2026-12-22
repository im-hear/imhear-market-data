"""Keep source material on the worker host and pin the embedding space."""

import math
import os

import httpx

MODEL = "bge-m3:latest"
DIGEST = "7907646426070047a77226ac3e684fbbe8410524f7b4a74d02837e43f2146bab"
VERSION = f"{MODEL}@{DIGEST}"
BATCH = 16
DIM = 1024


def validate(vectors, count):
    if not isinstance(vectors, list) or len(vectors) != count:
        raise ValueError("Unexpected vector count")
    for vector in vectors:
        if (
            not isinstance(vector, list)
            or len(vector) != DIM
            or not all(
                type(x) in (float, int) and -1 <= x <= 1 and math.isfinite(x) for x in vector
            )
            or not 0.99 <= math.hypot(*vector) <= 1.01
        ):
            raise ValueError("Invalid unit embedding")
    return vectors


class Embedder:
    def __init__(self, transport=None):
        port = int(os.environ.get("RAG_OLLAMA_PORT", "11434"))
        if not 1 <= port <= 65535:
            raise ValueError("Invalid Ollama port")
        self.http = httpx.Client(
            base_url=f"http://127.0.0.1:{port}",
            timeout=60,
            follow_redirects=False,
            trust_env=False,
            transport=transport,
        )

    def close(self):
        self.http.close()

    def check_model(self):
        models = self.http.get("/api/tags").raise_for_status().json()["models"]
        if not any(m["name"] == MODEL and m["digest"] == DIGEST for m in models):
            raise ValueError("BGE-M3 model digest mismatch")

    def embed(self, texts):
        if not 1 <= len(texts) <= BATCH:
            raise ValueError("Invalid batch")
        self.check_model()
        body = (
            self.http.post("/api/embed", json=dict(model=MODEL, input=texts, truncate=False))
            .raise_for_status()
            .json()
        )
        if body.get("model") != MODEL:
            raise ValueError("Unexpected embedding model")
        return validate(body.get("embeddings"), len(texts))
