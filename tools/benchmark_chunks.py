"""CPU-only preparation, no database or upstream I/O."""

from statistics import median
from time import perf_counter

from imhear_market_data.rag.source import clean, split

text = "공시  본문과 거래 조건을 확인합니다.\r\n" * 800
times = []
for run in range(510):
    start = perf_counter()
    normalized = clean(text)
    chunks = list(split(normalized))
    elapsed = (perf_counter() - start) * 1000
    assert "".join(c for _, _, c in chunks) == normalized
    if run >= 10:
        times.append(elapsed)
print(
    "chars",
    len(text),
    "chunks",
    len(chunks),
    "p50/p95 ms",
    round(median(times), 3),
    round(sorted(times)[474], 3),
)
