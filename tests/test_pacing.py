"""Real async runs with every pause shortened 100x. Run: python3 -m unittest discover tests"""
import asyncio
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import pacing  # noqa: E402

_real_sleep = asyncio.sleep


async def _fast_sleep(s, *a):
    await _real_sleep(s / 100)


class Bot:
    def __init__(self):
        self.sent, self.typing, self.seen = [], 0, []

    async def send_message(self, chat_id, text, biz=None, reply_to_message_id=None):
        self.sent.append(text)

    async def send_typing(self, chat_id, biz=None):
        self.typing += 1

    async def mark_seen(self, biz, chat_id, message_id):
        self.seen.append(message_id)


class Agent:
    def __init__(self, replies, seconds=1):
        self.replies, self.seconds, self.calls = list(replies), seconds, []

    async def respond(self, history, user_message, image_data=None):
        self.calls.append(user_message)
        await asyncio.sleep(self.seconds)
        return self.replies.pop(0) if self.replies else "ok"


async def until(cond, timeout=8):
    for _ in range(int(timeout / 0.005)):
        if cond():
            return
        await _real_sleep(0.005)
    raise AssertionError("timed out")


class PacingTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        for d in (pacing.sessions, pacing.debounce_tasks, pacing.message_buffers,
                  pacing._PENDING_TASKS, pacing._PENDING_TEXTS, pacing._CHAT_LOCKS):
            d.clear()
        p = mock.patch("asyncio.sleep", _fast_sleep)
        p.start()
        self.addCleanup(p.stop)

    def warm(self):
        """Put chat 1 in the middle of an active conversation."""
        pacing.sessions["1"] = pacing.SessionState(last_active=pacing.time.monotonic())

    async def test_burst_gets_one_answer(self):
        bot, agent = Bot(), Agent(["hello"])
        for i, t in enumerate(["hi", "are you open today", "??"]):
            await pacing.on_message(bot, agent, 1, i, t, biz_conn="b")
        await until(lambda: bot.sent)
        self.assertEqual(agent.calls, ["hi\nare you open today??"])
        self.assertEqual(bot.sent, ["hello"])
        self.assertEqual(bot.seen, [2])
        self.assertGreater(bot.typing, 0)

    async def test_message_during_slow_model_call_restarts_with_both(self):
        self.warm()
        bot, agent = Bot(), Agent(["both"], seconds=40)
        await pacing.on_message(bot, agent, 1, 1, "one")
        await until(lambda: agent.calls)
        await pacing.on_message(bot, agent, 1, 2, "two")
        await until(lambda: bot.sent)
        self.assertEqual(agent.calls, ["one", "one\ntwo"])
        self.assertEqual(bot.sent, ["both"])
        users = [m["content"] for m in pacing.sessions["1"].history if m["role"] == "user"]
        self.assertEqual(users, ["one\ntwo"])

    async def test_peek_ahead_drops_stale_reply(self):
        self.warm()
        bot, agent = Bot(), Agent(["stale", "fresh"], seconds=5)
        await pacing.on_message(bot, agent, 1, 1, "one")
        await until(lambda: agent.calls)
        await pacing.on_message(bot, agent, 1, 2, "two")
        await until(lambda: bot.sent)
        self.assertEqual(agent.calls, ["one", "one\ntwo"])
        self.assertEqual(bot.sent, ["fresh"])

    async def test_interrupted_delivery_remembers_only_what_was_sent(self):
        self.warm()
        long = "word " * 20
        bot, agent = Bot(), Agent([f"first[split]{long}[split]third", "second answer"])
        await pacing.on_message(bot, agent, 1, 1, "one")
        await until(lambda: bot.sent)
        await pacing.on_message(bot, agent, 1, 2, "wait")
        await until(lambda: "second answer" in bot.sent)
        await _real_sleep(0.05)
        self.assertEqual(bot.sent, ["first", "second answer"])
        said = [m["content"] for m in pacing.sessions["1"].history if m["role"] == "assistant"]
        self.assertEqual(said, ["first", "second answer"])

    async def test_edit_before_answer(self):
        bot, agent = Bot(), Agent(["ok"])
        await pacing.on_message(bot, agent, 1, 7, "helo")
        pacing.on_edit("1", 7, "hello")
        await until(lambda: bot.sent)
        self.assertEqual(agent.calls, ["hello"])


if __name__ == "__main__":
    unittest.main()
