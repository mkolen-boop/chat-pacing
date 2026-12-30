"""
Conversation pacing for chat agents: debounce, read pauses, cancel-and-merge,
peek-ahead and interruptible delivery.

The logic comes from a working chat bot. The few lines that connect the
pieces are marked "glue".
"""
from __future__ import annotations

import asyncio
import logging
import os
import random
import re
import time
from dataclasses import dataclass, field
from typing import Protocol

from delivery import deliver, split_into_chunks

log = logging.getLogger(__name__)

MAX_HISTORY = 20

# How long to wait for more messages before processing (debounce)
DEBOUNCE_SECONDS = float(os.getenv("DEBOUNCE_SECONDS", "5.0"))
_NO_DELAYS = bool(os.getenv("TEST_NO_DELAYS"))

# Gap in seconds after which a conversation is considered "cold"
COLD_GAP_SECONDS   = float(os.getenv("COLD_GAP_MINUTES", "60")) * 60
MEDIUM_GAP_SECONDS = 2 * 60   # 2+ min gap = medium pause (4-6 min)
ACTIVE_GAP_SECONDS = 40        # within 40s = actively chatting, use shorter read pause


# glue: the two objects you provide
class Bot(Protocol):
    async def send_message(self, chat_id: int, text: str, business_connection_id: str | None = None,
                           reply_to_message_id: int | None = None) -> None: ...
    async def send_typing(self, chat_id: int, business_connection_id: str | None = None) -> None: ...
    async def mark_seen(self, business_connection_id: str, chat_id: int, message_id: int) -> None: ...


class Agent(Protocol):
    async def respond(self, history: list[dict], user_message: str, image_data: bytes | None = None) -> str: ...


@dataclass
class SessionState:
    history: list[dict] = field(default_factory=list)
    business_connection_id: str | None = None  # set when bot is in Business mode
    last_active: float | None = None           # monotonic time of last reply
    delivery_cancel: asyncio.Event = field(default_factory=asyncio.Event)  # set when new msg arrives mid-delivery


sessions: dict[str, SessionState] = {}

# Debounce state — keyed by chat_id string
debounce_tasks: dict[str, asyncio.Task] = {}
message_buffers: dict[str, list[tuple[int, str, str | None, bytes | None, str | None, str | None]]] = {}
_buffer_start_time: dict[str, float] = {}  # when first message in current burst arrived

# Cancellable handle_message tasks — keyed by chat_id int
_PENDING_TASKS: dict[int, asyncio.Task] = {}
_PENDING_TEXTS: dict[int, str] = {}
_CHAT_LOCKS: dict[int, asyncio.Lock] = {}


# ---------------------------------------------------------------------------
# Debounce — collect burst messages, fire once after silence
# ---------------------------------------------------------------------------

async def _debounced_handle(
    bot: Bot,
    agent: Agent,
    chat_id: int,
    key: str,
    debounce_secs: float = DEBOUNCE_SECONDS,
) -> None:
    log.info("Debounce sleep start: chat_id=%s secs=%.1f", chat_id, debounce_secs)
    await asyncio.sleep(debounce_secs)
    if asyncio.current_task().cancelled():
        log.info("Debounce cancelled: chat_id=%s", chat_id)
        return
    log.info("Debounce fired: chat_id=%s", chat_id)
    messages = message_buffers.pop(key, [])
    _buffer_start_time.pop(key, None)
    if not messages:
        log.info("Debounce fired but no messages: chat_id=%s", chat_id)
        return
    last_message_id = messages[-1][0]
    # Smart combine: punctuation-only follow-ups (? ! ... etc.) get appended to prev message
    _PUNCT_ONLY = re.compile(r'^[\W]+$')
    parts: list[str] = []
    for m in messages:
        t = m[1]
        if parts and _PUNCT_ONLY.match(t.strip()):
            parts[-1] = parts[-1].rstrip() + t.strip()
        else:
            parts.append(t)
    biz_conn = next((m[2] for m in reversed(messages) if m[2]), None)
    all_image_data = [m[3] for m in messages if len(m) > 3 and m[3]]
    image_data = all_image_data[0] if all_image_data else None
    username = next((m[4] for m in reversed(messages) if len(m) > 4 and m[4]), None)
    reply_to_text = next((m[5] for m in messages if len(m) > 5 and m[5]), None)
    audio_duration = max((m[6] for m in messages if len(m) > 6 and m[6]), default=0)
    reply_to_is_agent = next((m[8] for m in messages if len(m) > 8 and m[8]), False)

    if len(parts) > 1:
        combined_text = "\n".join(parts)
        log.info("Batched %d messages for chat_id=%s: %r", len(parts), chat_id, combined_text)
    else:
        combined_text = parts[0]
    _prev = _PENDING_TASKS.get(chat_id)
    if _prev and not _prev.done():
        _prev.cancel()
        _prev_text = _PENDING_TEXTS.pop(chat_id, None)
        if _prev_text:
            combined_text = _prev_text + "\n" + combined_text
            # Clean up partial history entry that may have been appended before cancellation
            _sess = sessions.get(str(chat_id))
            if _sess and _sess.history and _sess.history[-1].get("role") == "user":
                _last_no_time = re.sub(r'^\[\d{2}:\d{2}\]\s*', '', _sess.history[-1].get("content", ""))
                if _last_no_time.strip() == _prev_text.strip():
                    _sess.history.pop()
            log.info("Merged cancelled task text for chat_id=%s: %r", chat_id, combined_text)
    _PENDING_TEXTS[chat_id] = combined_text
    log.info("Spawning handle_message task for chat_id=%s text=%r", chat_id, combined_text[:60])
    t = asyncio.create_task(handle_message(bot, agent, chat_id, last_message_id, combined_text, biz_conn, image_data, username, reply_to_text, audio_duration, reply_to_is_agent))
    _PENDING_TASKS[chat_id] = t


# ---------------------------------------------------------------------------
# Message handler
# ---------------------------------------------------------------------------

async def handle_message(
    bot: Bot,
    agent: Agent,
    chat_id: int,
    message_id: int,
    text: str,
    business_connection_id: str | None = None,
    image_data: bytes | None = None,
    username: str | None = None,
    reply_to_text: str | None = None,
    audio_duration: int = 0,
    reply_to_is_agent: bool = False,
) -> None:
    key = str(chat_id)
    session = sessions.setdefault(key, SessionState())

    lock = _CHAT_LOCKS.setdefault(chat_id, asyncio.Lock())
    async with lock:
        await _handle_message_inner(
            bot, agent, chat_id, message_id, text, business_connection_id,
            image_data, username, reply_to_text, audio_duration, session, reply_to_is_agent,
        )


async def _handle_message_inner(
    bot: "Bot",
    agent: "Agent",
    chat_id: int,
    message_id: int,
    text: str,
    business_connection_id: str | None,
    image_data: bytes | None,
    username: str | None,
    reply_to_text: str | None,
    audio_duration: int,
    session: "SessionState",
    reply_to_is_agent: bool = False,
) -> None:
    # Remember the connection ID for this chat
    if business_connection_id:
        session.business_connection_id = business_connection_id

    biz_conn = session.business_connection_id

    # ── Step 1: Cold vs warm conversation ──
    now = time.monotonic()
    is_cold = session.last_active is None or (now - session.last_active) > COLD_GAP_SECONDS
    gap_hours = (now - session.last_active) / 3600 if (is_cold and session.last_active is not None) else 0.0

    _mark_seen_now = False  # whether to send read receipt (deferred until after paused check)
    if audio_duration > 0:
        # Voice message or video note — the agent "listens" for the full duration before responding
        log.debug("Listening pause %ds for chat_id=%s (audio)", audio_duration, chat_id)
        if not _NO_DELAYS:
            await asyncio.sleep(audio_duration)
        _mark_seen_now = True
    elif is_cold:
        # Cold conversation — the agent was "away", simulate it noticing the message late
        if session.last_active is None:
            cold_read_pause = random.uniform(38.0, 42.0)  # first ever message — ~40 sec
        else:
            cold_read_pause = random.uniform(600.0, 840.0)  # cold gap — 10–14 min
        log.debug("Cold read pause %.1fs for chat_id=%s (gap=%.1fh)", cold_read_pause, chat_id, gap_hours)
        if not _NO_DELAYS:
            await asyncio.sleep(cold_read_pause)
        # mark_seen deferred — will happen just before typing (step 7)
    else:
        gap = (now - session.last_active) if session.last_active is not None else 0
        if gap >= MEDIUM_GAP_SECONDS:
            # Medium gap (2+ min) — stepped away briefly, takes 4–6 min to respond
            read_pause = random.uniform(120.0, 300.0)
            log.debug("Medium read pause %.1fs for chat_id=%s", read_pause, chat_id)
            if not _NO_DELAYS:
                await asyncio.sleep(read_pause)
            _mark_seen_now = True
        else:
            # Active conversation: mark seen immediately (it's in the chat right now)
            is_active = gap < ACTIVE_GAP_SECONDS
            if not is_active:
                read_pause = random.uniform(0.8, 1.4)
                log.debug("Reading pause %.1fs for chat_id=%s (active=%s)", read_pause, chat_id, is_active)
                if not _NO_DELAYS:
                    await asyncio.sleep(read_pause)
            _mark_seen_now = True

    # glue: read receipt
    if _mark_seen_now and biz_conn:
        await bot.mark_seen(biz_conn, chat_id, message_id)

    session.history.append({"role": "user", "content": text})
    _llm_start_at = time.monotonic()

    # Cold mark_seen — the agent "opens the app" just before typing
    if is_cold and biz_conn:
        await bot.mark_seen(biz_conn, chat_id, message_id)
        if not _NO_DELAYS:
            await asyncio.sleep(4.0)  # pause after read receipt before typing starts

    # Small "thinking" pause before typing starts (active conversations only)
    if not is_cold and not _NO_DELAYS:
        await asyncio.sleep(random.uniform(0.8, 1.4))

    # Start typing indicator in parallel with LLM call
    async def _keep_typing() -> None:
        while True:
            await bot.send_typing(chat_id, biz_conn)
            await asyncio.sleep(4)
    _typing_task = asyncio.create_task(_keep_typing())

    t0 = time.monotonic()
    try:
        reply = await agent.respond(history=session.history, user_message=text, image_data=image_data)  # glue
    except Exception:
        _typing_task.cancel()
        log.exception("Agent error for chat_id=%s", chat_id)
        return
    finally:
        _typing_task.cancel()
    log.info("LLM done in %.1fs for chat_id=%s", time.monotonic() - t0, chat_id)
    # LLM responded — remove from cancellable tasks so sending can't be interrupted
    _PENDING_TASKS.pop(chat_id, None)
    _PENDING_TEXTS.pop(chat_id, None)

    # ── Peek-ahead: absorb new messages that arrived during LLM call ──
    _key = str(chat_id)
    _peek_fired = False
    _buffered = message_buffers.pop(_key, [])
    log.info("Peek-ahead check: buffered=%d for chat_id=%s", len(_buffered), chat_id)
    if _buffered:
        if _key in debounce_tasks and not debounce_tasks[_key].done():
            debounce_tasks[_key].cancel()
        _meaningful = [m for m in _buffered if m[1] and len(m) > 7 and m[7] > _llm_start_at]
        _new_texts = [m[1] for m in _meaningful]
        if _new_texts:
            text = text + "\n" + "\n".join(_new_texts)
            session.history[-1] = {"role": "user", "content": text}  # glue
            log.info("Peek-ahead: %d new msgs, re-running LLM for chat_id=%s", len(_buffered), chat_id)
            try:
                reply = await agent.respond(history=session.history, user_message=text, image_data=image_data)  # glue
                _peek_fired = True
                log.info("Peek-ahead LLM done for chat_id=%s", chat_id)
            except Exception:
                log.exception("Peek-ahead LLM error for chat_id=%s — keeping original reply", chat_id)

    session.last_active = time.monotonic()

    # Past the cancellable window — remove from pending so we won't be interrupted mid-delivery
    _PENDING_TASKS.pop(chat_id, None)
    _PENDING_TEXTS.pop(chat_id, None)

    enriched = {"messages": split_into_chunks(reply)}  # glue
    # Split messages by \n\n in code — the model sometimes still returns paragraphs in one message
    _raw_messages = enriched.get("messages", [reply])
    _split_messages = []
    for _m in _raw_messages:
        _parts = [p.strip() for p in _m.split("\n\n") if p.strip()]
        _split_messages.extend(_parts if _parts else [_m])
    enriched["messages"] = _split_messages  # glue
    _pending_content = " ".join(_split_messages)  # glue

    session.delivery_cancel.clear()
    reply_to = message_id if random.random() < 0.40 else None
    first_chunk = True
    _any_chunk_sent = False
    _sent_chunks: list[str] = []

    async def send_chunk(t: str) -> None:
        nonlocal first_chunk, reply_to, _any_chunk_sent
        await bot.send_message(chat_id, t, biz_conn, reply_to_message_id=reply_to if first_chunk else None)
        first_chunk = False
        _any_chunk_sent = True
        _sent_chunks.append(t)

    _send_typing = lambda: bot.send_typing(chat_id, biz_conn)
    _msgs = [m for m in enriched.get("messages", [reply]) if m.strip()]
    await deliver(chunks=_msgs, send_text_fn=send_chunk, send_typing_fn=_send_typing, cancel_event=session.delivery_cancel)

    # History = exactly what was delivered
    if not session.delivery_cancel.is_set():
        # Full delivery — use _pending_content as-is
        _history_content = _pending_content
    elif _sent_chunks:  # glue
        # Text-only, cancelled mid-delivery — use only sent chunks
        _history_content = " ".join(_sent_chunks)  # glue
    else:
        _history_content = None
    if _history_content:
        session.history.append({"role": "assistant", "content": _history_content})
        if len(session.history) > MAX_HISTORY:
            session.history = session.history[-MAX_HISTORY:]


# ---------------------------------------------------------------------------
# Entry points: call these from your own polling loop or webhook
# ---------------------------------------------------------------------------

# glue: signature only
async def on_message(
    bot: Bot,
    agent: Agent,
    chat_id: int,
    message_id: int,
    text: str,
    biz_conn: str | None = None,
    image_data: bytes | None = None,
    username: str | None = None,
    reply_to_text: str | None = None,
    audio_duration: int = 0,
    reply_to_is_agent: bool = False,
) -> None:
    # Mark seen immediately if active conversation (it's in the chat right now)
    _sess_pre = sessions.get(str(chat_id))
    _gap_pre = (time.monotonic() - _sess_pre.last_active) if (_sess_pre and _sess_pre.last_active) else float("inf")
    if biz_conn and _gap_pre < ACTIVE_GAP_SECONDS:  # glue
        asyncio.create_task(bot.mark_seen(biz_conn, chat_id, message_id))

    # Debounce: collect burst messages, fire once after silence
    key = str(chat_id)
    _now_mono = time.monotonic()
    if key in debounce_tasks and not debounce_tasks[key].done():
        debounce_tasks[key].cancel()
    else:
        # First message in this burst — record start time
        _buffer_start_time[key] = _now_mono
    message_buffers.setdefault(key, []).append((message_id, text, biz_conn, image_data, username, reply_to_text, audio_duration, time.monotonic(), reply_to_is_agent))
    if key in sessions:
        sessions[key].delivery_cancel.set()
    _sess = sessions.get(key)
    _gap = (_now_mono - _sess.last_active) if (_sess and _sess.last_active) else float("inf")
    if _NO_DELAYS:
        _debounce = 0.0
        _gap_label = "test"
    elif _sess is None or _sess.last_active is None:
        _debounce = 30.0
        _gap_label = "first"
    elif _gap < MEDIUM_GAP_SECONDS:
        _debounce = random.uniform(8.0, 11.0)
        _gap_label = "active"
    elif _gap < COLD_GAP_SECONDS:
        _debounce = 40.0
        _gap_label = "medium"
    else:
        _debounce = 60.0
        _gap_label = "cold"
    log.info("Debounce %.1fs [%s, gap=%.0fs] for chat_id=%s", _debounce, _gap_label, _gap if _gap != float("inf") else -1, chat_id)
    debounce_tasks[key] = asyncio.create_task(
        _debounced_handle(bot, agent, chat_id, key, _debounce)
    )


# glue: signature only
def on_edit(edit_chat_id: str, edit_msg_id: int, edit_text: str) -> None:
    if edit_text and edit_chat_id in message_buffers:
        buf = message_buffers[edit_chat_id]
        for i, entry in enumerate(buf):
            if entry[0] == edit_msg_id:
                buf[i] = (entry[0], edit_text) + entry[2:]
                log.info("Edited message %s updated in buffer for chat_id=%s", edit_msg_id, edit_chat_id)
                break
