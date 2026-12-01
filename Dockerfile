FROM ghcr.io/astral-sh/uv:0.13.10 AS uv
FROM python:3.13-slim
COPY --from=uv /uv /uvx /bin/
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv sync --frozen --no-dev
ENV PATH="/app/.venv/bin:$PATH"
USER 10001
EXPOSE 8001
CMD ["uvicorn", "imhear_market_data.main:app", "--host", "0.0.0.0", "--port", "8001"]
