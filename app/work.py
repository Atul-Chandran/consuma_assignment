"""
The single "work" function shared by both the sync and async code paths.

Keeping this in one place is the whole point of the exercise: sync and
async are just two different *delivery mechanisms* for the same result,
not two different implementations of the business logic.

"Work" here: given a block of text, compute basic stats plus a content
hash. Execution time scales mildly with input size, so under a load test
you actually see queueing/latency effects instead of everything finishing
instantly.
"""

from __future__ import annotations

import hashlib
import time
from collections import Counter
from typing import Any


def do_work(payload: dict[str, Any]) -> dict[str, Any]:
    """Deterministic, CPU-bound-ish work on a text payload.

    Args:
        payload: expects {"text": str}. Falls back to str(payload) if
            "text" is missing, so the endpoint never 500s on odd input.

    Returns:
        A JSON-serialisable result dict.
    """
    text = str(payload.get("text", payload))

    # Simulate non-trivial work proportional to input size, so latency
    # percentiles under load actually mean something. Capped so a huge
    # payload can't be used to DoS a worker.
    simulated_ms = min(len(text) * 0.05, 250)
    time.sleep(simulated_ms / 1000)

    words = text.split()
    word_freq = Counter(w.lower().strip(".,!?;:\"'") for w in words)
    top_words = word_freq.most_common(5)

    return {
        "char_count": len(text),
        "word_count": len(words),
        "top_words": top_words,
        "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "processed_at": time.time(),
    }
