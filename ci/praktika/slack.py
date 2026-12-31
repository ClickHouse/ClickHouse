import dataclasses
import json
import os
from typing import Any, Dict, List, Optional, Union

from .secret import Secret, SecretFetchFailed, SecretMisconfigured


class SlackError(RuntimeError):
    """A Slack request failed, or the poster is not configured. Carries the
    ``error`` code Slack returned (e.g. ``not_in_channel``, ``invalid_auth``)."""


class Slack:
    """Post/reply/update messages and upload files via the Slack Web API.

    Token: the ``token`` arg, else ``SLACK_BOT_TOKEN``, else the SSM parameter
    named by ``Settings.SECRET_SLACK_BOT_TOKEN``. The bot must be in the target
    channel (or hold ``chat:write.public`` for public channels).

        slack = Slack()
        head = slack.post("C0123456789", text="*Daily statistics*")
        slack.reply(head, text="42 queries, p99 1.2s")
        slack.upload_file("C0123456789", file_path="stats.png", thread_ts=head)
    """

    API_URL = "https://slack.com/api"

    @dataclasses.dataclass
    class Message:
        """Result of a post/reply/update/upload. Pass it (or its ``ts``) as
        ``thread_ts`` to thread or to `update`; ``ts`` is empty for an upload."""

        ok: bool
        channel: str = ""
        ts: str = ""
        # Thread root: the ts to reply under. Equals ``ts`` for a top-level
        # message, or the parent thread's ts for a reply.
        thread_ts: str = ""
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
        # Resolved lazily so dry_run and local use never touch the secret store.
        self._token = token
        self.dry_run = dry_run
        self.timeout = timeout

    @property
    def token(self) -> str:
        if self._token is None:
            self._token = self._resolve_token()
        return self._token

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
            # Reply under the thread root, never a reply's own ts.
            return value.thread_ts or value.ts
        return str(value)

    # ------------------------------------------------------------------ #
    #  low-level HTTP against the Slack Web API                          #
    # ------------------------------------------------------------------ #
    def _require_token(self) -> None:
        try:
            token = self.token
        except (SecretFetchFailed, SecretMisconfigured) as e:
            raise SlackError(f"Slack bot token could not be resolved: {e}") from e
        if not token:
            raise SlackError(
                "Slack bot token is not configured: set the SLACK_BOT_TOKEN env var "
                "or Settings.SECRET_SLACK_BOT_TOKEN (SSM parameter name)"
            )

    def _api_json(self, method: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        """POST a JSON body to a Slack method."""
        return self._call(
            method,
            json.dumps(payload).encode("utf-8"),
            "application/json; charset=utf-8",
        )

    def _api_form(self, method: str, params: Dict[str, Any]) -> Dict[str, Any]:
        """POST a form-urlencoded body (the file-upload handshake rejects JSON)."""
        import urllib.parse

        return self._call(
            method,
            urllib.parse.urlencode(params).encode("utf-8"),
            "application/x-www-form-urlencoded",
        )

    def _call(self, method: str, data: bytes, content_type: str) -> Dict[str, Any]:
        """POST to a Slack Web API method and return the parsed response. Every
        failure - transport error, timeout, non-JSON body or ``ok: false`` - is
        raised as `SlackError`, the one exception this module documents."""
        import urllib.error
        import urllib.request

        self._require_token()
        req = urllib.request.Request(
            f"{self.API_URL}/{method}",
            data=data,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Content-Type": content_type,
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                body = resp.read().decode("utf-8")
        except (urllib.error.URLError, OSError) as e:
            raise SlackError(f"Slack API [{method}] request failed: {e}") from e
        try:
            res = json.loads(body)
        except ValueError as e:
            raise SlackError(f"Slack API [{method}] returned invalid JSON: {e}") from e
        if not isinstance(res, dict):
            raise SlackError(
                f"Slack API [{method}] returned a non-object response: {res!r}"
            )
        if not res.get("ok", False):
            raise SlackError(
                f"Slack API [{method}] failed: {res.get('error', 'unknown error')} "
                f"(response: {res})"
            )
        return res

    @staticmethod
    def _message_from_response(
        res: Dict[str, Any], thread_root: str = ""
    ) -> "Slack.Message":
        ts = res.get("ts", "")
        return Slack.Message(
            ok=res.get("ok", False),
            channel=res.get("channel", ""),
            ts=ts,
            thread_ts=thread_root or ts,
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
        """Post to ``channel`` (an id or ``#name``) with ``text`` (mrkdwn) and/or
        ``blocks``; with blocks, ``text`` is the notification fallback. Pass
        ``thread_ts`` (a ts or a `Message`) to post in a thread. Returns a
        `Message` whose ``ts`` anchors the thread."""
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
            return Slack.Message(
                ok=True,
                channel=channel,
                ts="dry-run",
                thread_ts=ts or "dry-run",
                raw=payload,
            )

        return self._message_from_response(
            self._api_json("chat.postMessage", payload), thread_root=ts or ""
        )

    def reply(
        self,
        parent: "Slack.Message",
        text: Optional[str] = None,
        blocks: Optional[List[Dict[str, Any]]] = None,
        broadcast: bool = False,
        **kwargs: Any,
    ) -> "Slack.Message":
        """Reply in the thread of a previously posted `Message`. Chaining replies
        (replying to a reply) stays in the same thread - the root ts is used."""
        assert (
            isinstance(parent, Slack.Message) and parent.channel and parent.ts
        ), "reply() needs a Message returned by post() with a channel and ts"
        return self.post(
            channel=parent.channel,
            text=text,
            blocks=blocks,
            thread_ts=parent,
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
                ok=True,
                channel=message.channel,
                ts=message.ts,
                thread_ts=message.thread_ts,
                raw=payload,
            )

        return self._message_from_response(
            self._api_json("chat.update", payload), thread_root=message.thread_ts
        )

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
        """Upload a file to ``channel`` (e.g. a chart PNG). Give ``file_path`` or
        in-memory ``content``; ``thread_ts`` places it in a thread. Uses
        ``files.getUploadURLExternal`` + ``files.completeUploadExternal``."""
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
        import urllib.error
        import urllib.request

        req = urllib.request.Request(
            upload_url,
            data=content,
            headers={"Content-Type": "application/octet-stream"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                resp.read()
        except (urllib.error.URLError, OSError) as e:
            raise SlackError(f"Slack file upload failed: {e}") from e

    # ------------------------------------------------------------------ #
    #  small formatting helpers for Slack mrkdwn                         #
    # ------------------------------------------------------------------ #
    @staticmethod
    def link(url: str, text: Optional[str] = None) -> str:
        """Format a Slack mrkdwn link: ``<url|text>`` (or ``<url>``)."""
        return f"<{url}|{text}>" if text else f"<{url}>"
