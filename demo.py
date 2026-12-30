"""Try it in the terminal, no keys needed: python3 demo.py

Send a few short lines in a row, or type while it is answering.
"""
import asyncio
import time

import pacing


class ConsoleBot:
    async def send_message(self, chat_id, text, business_connection_id=None, reply_to_message_id=None):
        print(f"bot: {text}", flush=True)

    async def send_typing(self, chat_id, business_connection_id=None):
        print("     typing...", flush=True)

    async def mark_seen(self, business_connection_id, chat_id, message_id):
        print("     seen", flush=True)


class EchoAgent:
    """Replace respond() with your model call."""

    async def respond(self, history, user_message, image_data=None):
        await asyncio.sleep(2)
        lines = user_message.split("\n")
        return f"Got {len(lines)} message(s) from you.[split]The last one was: {lines[-1]}[split]Anything else?"


async def main():
    # Start as an active chat. A brand new one waits over a minute before the first answer.
    pacing.sessions["1"] = pacing.SessionState(last_active=time.monotonic())
    bot, agent, message_id = ConsoleBot(), EchoAgent(), 0
    print("Type something. Ctrl+C to quit.")
    while True:
        text = (await asyncio.to_thread(input)).strip()
        if text:
            message_id += 1
            await pacing.on_message(bot, agent, 1, message_id, text)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, EOFError):
        pass
