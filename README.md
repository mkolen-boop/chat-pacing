# chat-pacing

Message timing for AI chat agents. It waits until the person has finished typing, answers once, sends the answer in parts, and stops if they write again.

[Українською](README.uk.md)

![Two chats side by side. A typical bot answers three short messages three times. With chat-pacing the bot waits, shows typing and answers once](assets/demo.gif)

<sub>The replies are examples. The chat-pacing timing is a real recording, shown at 3× speed.</sub>

Most chat bots answer every message separately and instantly. Send "hi", "are you open today" and "??" and you get three answers. Here you get one.

The logic comes from a working chat bot. Python 3.10+, no dependencies.

## What it does

```mermaid
flowchart LR
    A[Message] --> B[Wait for more]
    B -->|another message| B
    B --> C[Read pause]
    C --> D[Typing + model call]
    D -->|new message| E[Ask again with everything]
    E --> F
    D --> F[Send in parts]
    F -->|new message| G[Stop, remember only what was sent]
    G --> B
```

- **Debounce.** Messages sent in a row become one request. A lone `??` is attached to the message before it.
- **Read pauses.** They depend on how long the chat has been quiet.
- **Cancel and merge.** If the person writes while the model is thinking, the old request is dropped and both messages go into a new one.
- **Peek-ahead.** If the model finishes first but a new message is already waiting, the outdated answer is not sent.
- **Delivery in parts.** Long answers are split by sentence, by blank line, or where the model writes `[split]`. Typing time depends on length.
- **Interruption.** A new message stops the parts not sent yet. History keeps only what the person received, so the model never refers to something they didn't see.
- **Edits.** A message edited before the answer is updated in the buffer.

## Try it

```bash
git clone https://github.com/mkolen-boop/chat-pacing
cd chat-pacing
python3 demo.py
```

Send a few lines in a row, then type while it is answering.

## Use it

Copy `pacing.py` and `delivery.py` into your project. Provide two objects:

```python
class Bot:
    async def send_message(self, chat_id, text, business_connection_id=None, reply_to_message_id=None): ...
    async def send_typing(self, chat_id, business_connection_id=None): ...
    async def mark_seen(self, business_connection_id, chat_id, message_id): ...

class Agent:
    async def respond(self, history, user_message, image_data=None) -> str: ...
```

`history` already ends with the current message, so don't add `user_message` to it again.

Then call this for every incoming message:

```python
await pacing.on_message(bot, agent, chat_id, message_id, text)
```

And this for edits: `pacing.on_edit(str(chat_id), message_id, new_text)`.

`biz_conn` is a Telegram Business connection ID. Read receipts are sent only when you pass it.

## Timing

| Chat was quiet for | Waits for more messages | Then pauses |
|---|---|---|
| first message ever | 30 s | 38-42 s |
| under 40 s | 8-11 s | none |
| 40 s to 2 min | 8-11 s | 0.8-1.4 s |
| 2 to 60 min | 40 s | 2-5 min |
| over 60 min | 60 s | 10-14 min |

For voice messages the pause is the length of the recording. Typing runs at 60 words per minute, from 1.5 to 25 seconds per part.

These are the original bot's values, and they are slow. For customer support, cut the long pauses first: they are in `_handle_message_inner` and `on_message` in `pacing.py`. Typing speed is at the top of `delivery.py`.

`TEST_NO_DELAYS=1` turns off everything except the typing time.

## Limits

- State is kept in memory. It is lost on restart and works within one process only.
- If several images arrive together, only the first reaches the agent.
- `username` and `reply_to_text` are accepted but not passed to the agent.

## Tests

```bash
python3 -m unittest discover tests
```

MIT license.
