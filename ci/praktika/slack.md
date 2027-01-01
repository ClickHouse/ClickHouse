# Slack poster

`slack.py` provides `Slack`, a generic poster built on the Slack Web API and a
bot token. Use it to post daily statistics, alerts, release notifications, and
anything else to a Slack channel — as plain text, Block Kit layouts, or an
uploaded chart image.

Unlike an incoming webhook, a bot token can post to any channel the bot belongs
to, returns the message timestamp needed to thread follow-ups, and can upload
files.

## Setup

The bot token (`xoxb-...`) is resolved in this order:

1. the `token` passed to `Slack(token=...)`;
2. the `SLACK_BOT_TOKEN` environment variable;
3. the SSM parameter named by `Settings.SECRET_SLACK_BOT_TOKEN` — point this at
   your project's bot-token parameter.

The bot must be a member of the target channel (invite it with
`/invite @your-bot`), or hold the `chat:write.public` scope for public channels
it has not joined. Posting messages needs the `chat:write` scope; uploading
files needs `files:write`. A missing scope or a wrong channel surfaces as a
`SlackError`, never a silent no-op.

The target is a channel id such as `C0123456789` (recommended — find it under the
channel's *View channel details*), or a `#channel-name`. Uploads always require a
channel id.

## Usage

```python
from praktika import Slack

slack = Slack()  # token from env or SSM; pass dry_run=True to print instead of post

# a message; the returned Message carries the thread anchor (ts)
head = slack.post("C0123456789", text="*Daily statistics*")

# reply in its thread, and edit a message in place
slack.reply(head, text="42 queries, p99 1.2s")
slack.update(head, text="*Daily statistics* (updated)")

# Block Kit for a structured, colorful layout
slack.post(
    "C0123456789",
    text="Daily statistics",  # notification fallback for the blocks
    blocks=[
        {"type": "header", "text": {"type": "plain_text", "text": "Daily statistics"}},
        {"type": "section", "fields": [
            {"type": "mrkdwn", "text": "*Checks:*\n2066 (79 failed)"},
            {"type": "mrkdwn", "text": "*Pass rate:*\n96.2%"},
        ]},
    ],
)
```

### Posting a chart image

The module does not render charts — generate a PNG with your tool of choice
(matplotlib, the `dataviz` skill, QuickChart, ...) and upload the bytes or a
file path. Pass `thread_ts` to place the image inside an existing thread.

```python
head = slack.post("C0123456789", text=":bar_chart: *Daily statistics*")
slack.upload_file(
    head.channel,
    file_path="stats.png",
    title="Daily statistics",
    initial_comment="Today's numbers :point_down:",
    thread_ts=head,
)
```

`upload_file` uses Slack's current upload flow
(`files.getUploadURLExternal` → POST the bytes → `files.completeUploadExternal`).

## API

| Method | Purpose |
| --- | --- |
| `post(channel, text=, blocks=, thread_ts=, reply_broadcast=, ...)` | Post a message; returns a `Message`. |
| `reply(parent, text=, blocks=, broadcast=)` | Reply in the thread of a returned `Message`. |
| `update(message, text=, blocks=)` | Edit a previously posted `Message`. |
| `upload_file(channel, file_path=/content=, title=, initial_comment=, thread_ts=)` | Share a file (for example a chart PNG). |
| `Slack.link(url, text=)` | Format a Slack mrkdwn link `<url\|text>`. |

`Slack.Message` has `ok`, `channel`, `ts`, `thread_ts`, `error`, and `raw`; pass
it (or its `ts`) as `thread_ts` to thread follow-ups — chained replies stay under
the thread root. `dry_run=True` prints the payloads instead of calling Slack.
Every failure raises `SlackError` (both exported from `praktika`).
