"""
Human-like delivery layer.

Simulates realistic read + type delays and splits long responses
into multiple natural message chunks — so the agent feels like a person.
"""
from __future__ import annotations

import asyncio
import random
import re


# --------------------------------------------------------------------------
# Tuning constants
# --------------------------------------------------------------------------

READING_WPM  = 220    # how fast a human reads incoming message
TYPING_WPM   = 60      # how fast the persona "types"
MIN_READ_S   = 0.4    # minimum reading delay (seconds)
MAX_READ_S   = 3.5    # cap — don't stall too long
MIN_TYPE_S   = 1.5    # minimum typing delay
MAX_TYPE_S   = 25.0   # cap — nobody types a novel
VARIANCE     = 0.28   # ±28% random jitter on both delays

CHUNK_WORD_LIMIT = 45

_SENTENCE_END = re.compile(r'(?<=[.!?])\s+')


# --------------------------------------------------------------------------
# Public helpers
# --------------------------------------------------------------------------

def reading_delay(incoming_text: str) -> float:
    """Seconds to wait before we start 'typing' (simulates reading their message)."""
    words = len(incoming_text.split())
    base  = (words / READING_WPM) * 60
    delay = base * random.uniform(1 - VARIANCE, 1 + VARIANCE)
    return float(max(MIN_READ_S, min(delay, MAX_READ_S)))


def typing_delay(response_text: str) -> float:
    """Seconds to show 'typing…' indicator while composing a chunk."""
    words = len(response_text.split())
    base  = (words / TYPING_WPM) * 60
    delay = base * random.uniform(1 - VARIANCE, 1 + VARIANCE)
    return float(max(MIN_TYPE_S, min(delay, MAX_TYPE_S)))


def split_into_chunks(text: str) -> list[str]:
    """
    Split a response into multiple chat-sized messages.
    Honours [split] markers the model places for natural breaks first,
    then falls back to sentence-boundary splitting.
    """
    text = text.strip()
    if not text:
        return []

    # Honour explicit [split] markers the model placed
    if re.search(r'\[split\]', text, re.IGNORECASE):
        parts = [p.strip() for p in re.split(r'\[split\]', text, flags=re.IGNORECASE)]
        return [p for p in parts if p]

    # Short enough to send as one message
    if len(text.split()) <= CHUNK_WORD_LIMIT:
        return [text]

    # Split at sentence boundaries
    sentences = _SENTENCE_END.split(text)
    chunks: list[str] = []
    current: list[str] = []

    for sentence in sentences:
        candidate = " ".join(current + [sentence])
        if len(candidate.split()) > CHUNK_WORD_LIMIT and current:
            chunks.append(" ".join(current))
            current = [sentence]
        else:
            current.append(sentence)

    if current:
        chunks.append(" ".join(current))

    return chunks if chunks else [text]


async def deliver(
    chunks: list[str],
    send_text_fn,           # async fn(text: str) -> None
    send_typing_fn=None,    # async fn() -> None  (optional)
    inter_chunk_gap: float = 1.2,
    cancel_event=None,      # asyncio.Event — set externally to abort remaining chunks
) -> None:
    """
    Deliver message chunks one by one with realistic typing delays.

    Args:
        chunks:           List of text strings to send sequentially.
        send_text_fn:     Coroutine that actually sends a text message.
        send_typing_fn:   Coroutine that triggers the 'typing…' indicator.
        inter_chunk_gap:  Pause between consecutive chunks (seconds).
    """
    _TYPING_REFRESH = 4.0  # a typing indicator usually expires after ~5s, refresh before that

    for i, chunk in enumerate(chunks):
        if cancel_event and cancel_event.is_set():
            return

        t = typing_delay(chunk)

        if send_typing_fn:
            await send_typing_fn()
            elapsed = 0.0
            while elapsed < t:
                step = min(_TYPING_REFRESH, t - elapsed)
                await asyncio.sleep(step)
                elapsed += step
                if cancel_event and cancel_event.is_set():
                    return
                if elapsed < t and send_typing_fn:
                    await send_typing_fn()
        else:
            await asyncio.sleep(t)

        if cancel_event and cancel_event.is_set():
            return

        await send_text_fn(chunk)

        if i < len(chunks) - 1:
            await asyncio.sleep(inter_chunk_gap)
