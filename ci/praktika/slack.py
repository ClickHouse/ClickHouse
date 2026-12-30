import dataclasses
import json
import os
from typing import Any, Dict, List, Optional, Union

from .secret import Secret


class SlackError(RuntimeError):
    """A Slack Web API request failed or the poster is not configured. Slack reports
    application errors with HTTP 200 and ``{"ok": false, "error": ...}``, so this also
    carries the ``error`` code Slack returned (for example ``not_in_channel``,
    ``channel_not_found`` or ``invalid_auth``)."""


class Slack:
    """Generic Slack poster built on the Slack Web API and a bot token.

    One class to post messages to a channel, reply in a thread and upload files
    (for example a rendered statistics chart). Unlike an incoming webhook, a bot
    token can post to any channel the bot is a member of, returns the message
    timestamp needed to thread follow-ups, and can upload files.

    Token resolution order:
      1. the ``token`` passed to the constructor;
      2. the ``SLACK_BOT_TOKEN`` environment variable;
      3. the SSM parameter named by ``Settings.SECRET_SLACK_BOT_TOKEN``.

    The bot must be a member of the target channel (or hold the
    ``chat:write.public`` scope for public channels it has not joined), otherwise
    Slack answers with ``not_in_channel`` / ``channel_not_found``, surfaced here as
    a `SlackError`.

    Example:
        slack = Slack()
        head = slack.post("C0123456789", text="*Daily statistics*")
        slack.reply(head, text="42 queries, p99 1.2s")
        slack.upload_file("C0123456789", file_path="stats.png", thread_ts=head)
    """

    API_URL = "https://slack.com/api"

    @dataclasses.dataclass
    class Message:
        """The result of a post / reply / update / upload.

        ``ts`` is the message timestamp; pass it (or this whole object) as
        ``thread_ts`` to reply in the same thread, or to `update`. ``ts`` is empty
        for an upload, which does not return a thread anchor.
        """

        ok: bool
        channel: str = ""
        ts: str = ""
        error: str = ""
        raw: Optional[Dict[str, Any]] = None

        def __bool__(self) -> bool:
            return self.ok

    def __init__(
        self,
        token: Optional[str] = None,
        dry_run: bool = False,
        timeout: int = 15,
    ):
        self.token = token if token is not None else self._resolve_token()
        self.dry_run = dry_run
        self.timeout = timeout

    @staticmethod
    def _resolve_token() -> str:
        token = os.getenv("SLACK_BOT_TOKEN", "")
        if token:
            return token
        from .settings import Settings

        name = getattr(Settings, "SECRET_SLACK_BOT_TOKEN", "")
        if name:
            return Secret.Config(
                name=name, type=Secret.Type.AWS_SSM_PARAMETER
            ).get_value()
        return ""

    def is_configured(self) -> bool:
        return bool(self.token)

    @staticmethod
    def _as_ts(value: Union[str, "Slack.Message", None]) -> Optional[str]:
        if value is None:
            return None
        if isinstance(value, Slack.Message):
            return value.ts
        return str(value)

    # ------------------------------------------------------------------ #
    #  low-level HTTP against the Slack Web API                          #
    # ------------------------------------------------------------------ #
    def _require_token(self) -> None:
        if not self.token:
            raise SlackError(
                "Slack bot token is not configured: set the SLACK_BOT_TOKEN env var "
                "or Settings.SECRET_SLACK_BOT_TOKEN (SSM parameter name)"
            )

    def _api_json(self, method: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """POST a JSON body to ``api/<method>`` and return the parsed response,
        raising `SlackError` when Slack reports ``ok: false``."""
        import urllib.request

        self._require_token()
        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            f"{self.API_URL}/{method}",
            data=data,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json; charset=utf-8",
            },
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        if not res.get("ok", False):
            raise SlackError(
                f"Slack API [{method}] failed: {res.get('error', 'unknown error')} "
                f"(response: {res})"
            )
        return res

    def _api_form(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """POST a form-urlencoded body to ``api/<method>`` (used by the file-upload
        handshake, which does not accept JSON)."""
        import urllib.parse
        import urllib.request

        self._require_token()
        data = urllib.parse.urlencode(params).encode("utf-8")
        req = urllib.request.Request(
            f"{self.API_URL}/{method}",
            data=data,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            res = json.loads(resp.read().decode("utf-8"))
        if not res.get("ok", False):
            raise SlackError(
                f"Slack API [{method}] failed: {res.get('error', 'unknown error')} "
                f"(response: {res})"
            )
        return res

    @staticmethod
    def _message_from_response(res: Dict[str, Any]) -> "Slack.Message":
        return Slack.Message(
            ok=res.get("ok", False),
            channel=res.get("channel", ""),
            ts=res.get("ts", ""),
            error=res.get("error", ""),
            raw=res,
        )

    # ------------------------------------------------------------------ #
    #  messages                                                          #
    # ------------------------------------------------------------------ #
    def post(
        self,
        channel: str,
        text: Optional[str] = None,
        blocks: Optional[List[Dict[str, Any]]] = None,
        thread_ts: Union[str, "Slack.Message", None] = None,
        reply_broadcast: bool = False,
        unfurl_links: bool = False,
        unfurl_media: bool = True,
        **kwargs: Any,
    ) -> "Slack.Message":
        """Post a message to ``channel`` (a channel id like ``C0123456789`` or a
        ``#channel-name``). Provide ``text`` (Slack mrkdwn), ``blocks`` (Block Kit),
        or both; with blocks, ``text`` is used as the notification fallback.

        Pass ``thread_ts`` (a timestamp string or a returned `Message`) to post
        inside an existing thread; ``reply_broadcast`` also echoes the reply to the
        channel. Extra Slack ``chat.postMessage`` arguments can be passed via
        ``kwargs``. Returns a `Message` whose ``ts`` anchors the thread.
        """
        assert (
            text is not None or blocks is not None
        ), "Provide text and/or blocks to post"
        payload: Dict[str, Any] = {"channel": channel}
        if text is not None:
            payload["text"] = text
        if blocks is not None:
            payload["blocks"] = blocks
        ts = self._as_ts(thread_ts)
        if ts:
            payload["thread_ts"] = ts
            if reply_broadcast:
                payload["reply_broadcast"] = True
        payload["unfurl_links"] = unfurl_links
        payload["unfurl_media"] = unfurl_media
        payload.update(kwargs)

        if self.dry_run:
            print(f"DRY RUN: chat.postMessage {json.dumps(payload)}")
            return Slack.Message(ok=True, channel=channel, ts="dry-run", raw=payload)

        return self._message_from_response(self._api_json("chat.postMessage", payload))

    def reply(
        self,
        parent: "Slack.Message",
        text: Optional[str] = None,
        blocks: Optional[List[Dict[str, Any]]] = None,
        broadcast: bool = False,
        **kwargs: Any,
    ) -> "Slack.Message":
        """Reply in the thread of a previously posted `Message`."""
        assert (
            isinstance(parent, Slack.Message) and parent.channel and parent.ts
        ), "reply() needs a Message returned by post() with a channel and ts"
        return self.post(
            channel=parent.channel,
            text=text,
            blocks=blocks,
            thread_ts=parent.ts,
            reply_broadcast=broadcast,
            **kwargs,
        )

    def update(
        self,
        message: "Slack.Message",
        text: Optional[str] = None,
        blocks: Optional[List[Dict[str, Any]]] = None,
        **kwargs: Any,
    ) -> "Slack.Message":
        """Edit a previously posted `Message` in place (``chat.update``)."""
        assert (
            isinstance(message, Slack.Message) and message.channel and message.ts
        ), "update() needs a Message returned by post() with a channel and ts"
        assert (
            text is not None or blocks is not None
        ), "Provide text and/or blocks to update"
        payload: Dict[str, Any] = {"channel": message.channel, "ts": message.ts}
        if text is not None:
            payload["text"] = text
        if blocks is not None:
            payload["blocks"] = blocks
        payload.update(kwargs)

        if self.dry_run:
            print(f"DRY RUN: chat.update {json.dumps(payload)}")
            return Slack.Message(
                ok=True, channel=message.channel, ts=message.ts, raw=payload
            )

        return self._message_from_response(self._api_json("chat.update", payload))

    # ------------------------------------------------------------------ #
    #  file / image upload                                               #
    # ------------------------------------------------------------------ #
    def upload_file(
        self,
        channel: str,
        file_path: Optional[str] = None,
        content: Union[bytes, str, None] = None,
        filename: Optional[str] = None,
        title: Optional[str] = None,
        initial_comment: Optional[str] = None,
        thread_ts: Union[str, "Slack.Message", None] = None,
    ) -> "Slack.Message":
        """Upload a file to ``channel`` — for example a rendered statistics chart
        (PNG/SVG/PDF). Give either ``file_path`` or in-memory ``content`` (bytes, or
        str encoded as UTF-8). ``initial_comment`` is the message shown with the
        file, and ``thread_ts`` places the upload inside an existing thread.

        Uses the current Slack upload flow: ``files.getUploadURLExternal`` to obtain
        a one-time URL, a POST of the bytes to it, then
        ``files.completeUploadExternal`` to share the file into the channel. Returns
        a `Message`; its ``raw`` holds Slack's ``files`` metadata (``ts`` is unset —
        an upload does not return a thread anchor).
        """
        if content is None:
            assert file_path, "Provide file_path or content to upload"
            with open(file_path, "rb") as f:
                content_bytes = f.read()
        elif isinstance(content, str):
            content_bytes = content.encode("utf-8")
        else:
            content_bytes = content
        if not filename:
            filename = os.path.basename(file_path) if file_path else "upload.bin"

        if self.dry_run:
            print(
                f"DRY RUN: upload [{filename}] ({len(content_bytes)} bytes) "
                f"to [{channel}] thread_ts=[{self._as_ts(thread_ts)}]"
            )
            return Slack.Message(ok=True, channel=channel, raw={"filename": filename})

        # 1) reserve a one-time upload URL
        reserve = self._api_form(
            "files.getUploadURLExternal",
            {"filename": filename, "length": len(content_bytes)},
        )
        upload_url = reserve["upload_url"]
        file_id = reserve["file_id"]

        # 2) POST the raw bytes to the reserved URL (no bearer auth on this host)
        self._upload_bytes(upload_url, content_bytes)

        # 3) share the uploaded file into the channel / thread
        payload: Dict[str, Any] = {
            "files": json.dumps([{"id": file_id, "title": title or filename}]),
            "channel_id": channel,
        }
        if initial_comment:
            payload["initial_comment"] = initial_comment
        ts = self._as_ts(thread_ts)
        if ts:
            payload["thread_ts"] = ts
        res = self._api_form("files.completeUploadExternal", payload)
        return Slack.Message(ok=res.get("ok", False), channel=channel, raw=res)

    def _upload_bytes(self, upload_url: str, content: bytes) -> None:
        import urllib.request

        req = urllib.request.Request(
            upload_url,
            data=content,
            headers={"Content-Type": "application/octet-stream"},
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            resp.read()

    # ------------------------------------------------------------------ #
    #  small formatting helpers for Slack mrkdwn                         #
    # ------------------------------------------------------------------ #
    @staticmethod
    def link(url: str, text: Optional[str] = None) -> str:
        """Format a Slack mrkdwn link: ``<url|text>`` (or ``<url>``)."""
        return f"<{url}|{text}>" if text else f"<{url}>"
