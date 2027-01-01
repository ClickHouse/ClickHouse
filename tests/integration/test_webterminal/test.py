"""Regression tests for the `/webterminal` WebSocket endpoint.

The endpoint is enabled by default; the stateless test
`04141_webterminal_enabled_by_default.sh` covers that default. The opt-out
gate (`enable_webterminal` set to `false`) is exercised here, alongside the
enabled flow, because the endpoint is security-sensitive (browser-facing,
auth-in-band) and these guard against future regressions in the WebSocket
handshake, authentication, and gating paths.
"""

import base64
import json
import re
import secrets
import socket
import struct
import time

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import assert_eq_with_retry

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/webterminal.xml"],
)
# A second instance exercises the same endpoint behind an explicit
# `http_handlers` block (no `defaults`). This guards against regressions
# in the config-mode validator that, prior to this fix, only accepted
# `/js/uplot.js` and `/js/lz-string.js` for `handler_type = "js"` and so
# silently broke `/webterminal` for operators using explicit handler rules.
instance_http_handlers = cluster.add_instance(
    "node_http_handlers",
    main_configs=["configs/webterminal_http_handlers.xml"],
)
# A third instance exercises the operator-configured `Origin` allowlist
# (`webterminal_allowed_origins`). This guards the CSWSH protection on
# the WebSocket upgrade: a request with an allowed `Origin` must succeed,
# anything else must be rejected with `403` before `101`.
instance_allowed_origins = cluster.add_instance(
    "node_allowed_origins",
    main_configs=["configs/webterminal_allowed_origins.xml"],
)
# A fourth instance exercises the explicit opt-out: with `enable_webterminal`
# set to `false`, every request to `/webterminal` must be rejected with `403`
# before any WebSocket upgrade or HTML page is served.
instance_disabled = cluster.add_instance(
    "node_disabled",
    main_configs=["configs/webterminal_disabled.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def _ws_handshake(sock, host, path="/webterminal", origin=None):
    """Send a WebSocket upgrade and read until the end of the response headers.

    `origin`, when set, is sent as the `Origin` request header. This exercises
    the `Origin` enforcement on the upgrade (same-origin by default, allowlist
    when `webterminal_allowed_origins` is configured).
    """
    key = base64.b64encode(secrets.token_bytes(16)).decode()
    headers = [
        f"GET {path} HTTP/1.1",
        f"Host: {host}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {key}",
        "Sec-WebSocket-Version: 13",
    ]
    if origin is not None:
        headers.append(f"Origin: {origin}")
    request = "\r\n".join(headers) + "\r\n\r\n"
    sock.sendall(request.encode())

    response = b""
    while b"\r\n\r\n" not in response:
        chunk = sock.recv(4096)
        if not chunk:
            break
        response += chunk
    return response


def _ws_send_frame(sock, opcode, data):
    """Send a single masked WebSocket frame to the server."""
    mask = secrets.token_bytes(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))

    header = bytearray()
    header.append(0x80 | opcode)  # FIN | opcode
    length = len(data)
    if length < 126:
        header.append(0x80 | length)
    elif length < 65536:
        header.append(0x80 | 126)
        header += struct.pack(">H", length)
    else:
        header.append(0x80 | 127)
        header += struct.pack(">Q", length)
    header += mask
    sock.sendall(bytes(header) + masked)


def _ws_send_text(sock, payload):
    """Send a single masked WebSocket text (control) frame to the server."""
    _ws_send_frame(sock, 0x01, payload.encode("utf-8"))


def _ws_send_binary(sock, data):
    """Send a single masked WebSocket binary frame (terminal input) to the server."""
    _ws_send_frame(sock, 0x02, data)


def _ws_read_frame(sock, timeout=10.0):
    """Read one unmasked WebSocket frame from the server. Returns (opcode, payload) or None on EOF."""
    sock.settimeout(timeout)

    def _recv_exact(n):
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                return None
            buf += chunk
        return buf

    header = _recv_exact(2)
    if header is None:
        return None
    opcode = header[0] & 0x0F
    masked = (header[1] & 0x80) != 0
    length = header[1] & 0x7F
    if length == 126:
        extra = _recv_exact(2)
        if extra is None:
            return None
        length = struct.unpack(">H", extra)[0]
    elif length == 127:
        extra = _recv_exact(8)
        if extra is None:
            return None
        length = struct.unpack(">Q", extra)[0]
    if masked:
        # Server-to-client frames must not be masked.
        return None
    payload = _recv_exact(length) if length > 0 else b""
    if payload is None and length > 0:
        return None
    return opcode, payload


def _open_ws(host, port, origin=None):
    sock = socket.create_connection((host, port), timeout=10)
    # The server now requires a non-empty `Origin` on every upgrade (browser
    # WebSocket clients always send one). Default to a matching same-origin
    # header so existing tests exercise the happy path; tests that probe
    # `Origin` enforcement pass `origin=` explicitly.
    if origin is None:
        origin = f"http://{host}:{port}"
    response = _ws_handshake(sock, f"{host}:{port}", origin=origin)
    assert response.startswith(b"HTTP/1.1 101"), response
    return sock


def _attempt_ws(host, port, origin=None):
    """Like `_open_ws` but returns the raw status-line response without asserting `101`.

    Used by negative tests that expect the server to reject the upgrade
    with a non-`101` status (e.g. `403` for `Origin` violations).
    """
    sock = socket.create_connection((host, port), timeout=10)
    try:
        response = _ws_handshake(sock, f"{host}:{port}", origin=origin)
    finally:
        sock.close()
    return response


def test_enabled_endpoint_serves_html():
    """When the endpoint is enabled, plain `GET /webterminal` returns the HTML page."""
    response = instance.http_request("webterminal", method="GET")
    assert response.status_code == 200
    assert "ClickHouse" in response.text or "webterminal" in response.text.lower()


def test_disabled_endpoint_returns_403():
    """With `enable_webterminal` set to `false`, `/webterminal` must return `403`.

    Both `GET` (HTML page) and a WebSocket upgrade must be rejected before the
    handler does any work, and the body must point at the `enable_webterminal`
    setting.
    """
    response = instance_disabled.http_request("webterminal", method="GET")
    assert response.status_code == 403
    assert "enable_webterminal" in response.text

    head = instance_disabled.http_request("webterminal", method="HEAD")
    assert head.status_code == 403

    # Use a browser-valid upgrade (matching `Host` and a same-origin `Origin`)
    # so the `403` is attributable to `enable_webterminal=false` and not to the
    # independent missing-`Origin` rejection. Otherwise a regression that gates
    # only `GET`/`HEAD` but lets valid WebSocket upgrades through would still
    # pass here.
    host_header = f"{instance_disabled.ip_address}:8123"
    sock = socket.create_connection((instance_disabled.ip_address, 8123), timeout=10)
    try:
        response = _ws_handshake(
            sock, host_header, origin=f"http://{instance_disabled.ip_address}:8123"
        )
        assert response.startswith(b"HTTP/1.1 403"), response
    finally:
        sock.close()


def test_successful_auth_handshake():
    """A valid auth frame on the enabled endpoint must establish a session.

    The embedded `clickhouse-client` writes its banner / prompt to the PTY,
    which the server forwards as a binary WebSocket frame. The presence of
    such a frame (rather than an immediate close) signals a successful
    handshake and authentication.
    """
    sock = _open_ws(instance.ip_address, 8123)
    try:
        _ws_send_text(sock, json.dumps({"type": "auth", "user": "default", "password": ""}))

        frame = _ws_read_frame(sock, timeout=15.0)
        assert frame is not None, "Server closed the connection without sending any frame"
        opcode, payload = frame
        # 0x02 = binary frame (PTY data forwarded from clickhouse-client).
        # 0x08 = close frame, which would indicate auth or protocol failure.
        assert opcode == 0x02, (
            f"Expected binary PTY data after successful auth, got opcode={opcode:#x} payload={payload!r}"
        )
        assert payload, "Expected non-empty PTY data after successful auth"
    finally:
        sock.close()


def test_invalid_auth_rejects_session():
    """An auth frame with bad credentials must result in an explicit `1008` close frame.

    The handler catches the `Session::authenticate` exception and sends a
    deterministic policy-violation close (`1008`) so clients can distinguish
    login failure from network errors. We assert the close frame and its
    code strictly: an ungraceful EOF (`1006` to the browser) would be a
    regression of the explicit-close contract.
    """
    sock = _open_ws(instance.ip_address, 8123)
    try:
        _ws_send_text(
            sock,
            json.dumps({"type": "auth", "user": "default", "password": "definitely-wrong-password"}),
        )

        frame = _ws_read_frame(sock, timeout=15.0)
        assert frame is not None, (
            "Server closed the connection without an explicit close frame "
            "(client would see 1006, breaking the auth-failure contract)"
        )
        opcode, payload = frame
        assert opcode == 0x08, f"Expected close frame, got opcode={opcode:#x}"
        assert len(payload) >= 2, f"Close frame missing 2-byte status code, payload={payload!r}"
        code = struct.unpack(">H", payload[:2])[0]
        assert code == 1008, f"Expected close code 1008, got {code}"
    finally:
        sock.close()


def test_http_handlers_config_serves_webterminal_assets():
    """An explicit `http_handlers` block must be able to expose `/webterminal`
    together with the embedded xterm.js / xterm.css / addon assets.

    Before the fix, `handler_type = "js"` only accepted `/js/uplot.js` and
    `/js/lz-string.js`, so a deployment without the `<defaults/>` block
    could not serve the assets `webterminal.html` references and the
    terminal silently failed to initialize in the browser.
    """
    response = instance_http_handlers.http_request("webterminal", method="GET")
    assert response.status_code == 200, response.text
    assert b"xterm.min.js" in response.content

    # All assets referenced by `webterminal.html` must be reachable through
    # the same handler chain.
    js_assets = [
        ("js/xterm.min.js", "application/javascript"),
        ("js/xterm.min.css", "text/css"),
        ("js/addon-fit.min.js", "application/javascript"),
        ("js/addon-web-links.min.js", "application/javascript"),
    ]
    for path, expected_ct in js_assets:
        asset_response = instance_http_handlers.http_request(path, method="GET")
        assert asset_response.status_code == 200, f"{path} returned {asset_response.status_code}"
        content_type = asset_response.headers.get("content-type", "")
        assert expected_ct in content_type, f"{path}: unexpected content-type {content_type!r}"
        assert asset_response.content, f"{path}: empty body"



def test_origin_mismatch_rejected_same_origin():
    """A WebSocket upgrade with a foreign `Origin` must be rejected with `403` before `101`.

    By default (no `webterminal_allowed_origins`), the handler enforces
    same-origin: an `Origin` whose scheme + host differs from the request's
    `Host` is rejected. This is the browser-facing CSWSH protection.
    """
    response = _attempt_ws(instance.ip_address, 8123, origin="http://evil.example.com")
    assert response.startswith(b"HTTP/1.1 403"), response


def test_missing_origin_rejected():
    """A WebSocket upgrade without an `Origin` header must be rejected with `403`.

    Browsers always send `Origin` on a WebSocket upgrade, so a missing
    header is either a non-browser client or a forged upgrade attempt.
    The web terminal is an interactive PTY, so we reject unattributed
    upgrades rather than allow them through.
    """
    # _attempt_ws with origin=None sends no Origin header.
    response = _attempt_ws(instance.ip_address, 8123, origin=None)
    assert response.startswith(b"HTTP/1.1 403"), response


def test_origin_match_accepted_same_origin():
    """A WebSocket upgrade with a matching same-origin `Origin` must succeed.

    Locks in the default-allow path: a non-empty `Origin` whose scheme +
    host equals the request's `Host` must reach the `101` upgrade. Without
    this, a regression that rejects every non-empty origin (over-zealous
    CSWSH check) would still pass the negative tests above.
    """
    host = instance.ip_address
    sock = _open_ws(host, 8123, origin=f"http://{host}:8123")
    sock.close()


def test_allowed_origin_accepted_with_allowlist():
    """With `webterminal_allowed_origins` configured, an `Origin` in the list must succeed.

    This complements the same-origin negative test: when the operator opts
    into an explicit allowlist (typically because the deployment sits
    behind a TLS-terminating proxy that hides `https` from the server),
    listed origins must reach the `101` upgrade.
    """
    sock = _open_ws(
        instance_allowed_origins.ip_address, 8123, origin="https://example.com"
    )
    sock.close()


def test_disallowed_origin_rejected_with_allowlist():
    """With `webterminal_allowed_origins` configured, an `Origin` outside the list must be `403`.

    Symmetric to the positive case: the allowlist must actually exclude
    origins it doesn't name.
    """
    response = _attempt_ws(
        instance_allowed_origins.ip_address, 8123, origin="https://evil.example.com"
    )
    assert response.startswith(b"HTTP/1.1 403"), response


def test_oversized_preauth_frame_rejected_with_1009():
    """A pre-auth frame larger than the auth-stage cap (4 KiB) must trigger a `1009` close.

    Pre-auth, the server applies a tighter per-frame cap than the
    post-auth 16 MiB. The auth payload is tiny
    (`{"type":"auth","user":...,"password":...}`), so 4 KiB is enough
    for legitimate clients but rejects an unauthenticated peer that
    advertises a large payload to force an allocation.
    """
    sock = socket.create_connection((instance.ip_address, 8123), timeout=10)
    try:
        response = _ws_handshake(
            sock, f"{instance.ip_address}:8123", origin=f"http://{instance.ip_address}:8123"
        )
        assert response.startswith(b"HTTP/1.1 101"), response

        # Advertise a 5 KiB frame in the header without actually sending the body.
        oversize = 5 * 1024
        mask = secrets.token_bytes(4)
        header = bytearray()
        header.append(0x81)  # FIN | text opcode
        header.append(0x80 | 126)  # masked, extended 16-bit length follows
        header += struct.pack(">H", oversize)
        header += mask
        sock.sendall(bytes(header))

        frame = _ws_read_frame(sock, timeout=10.0)
        assert frame is not None, "Server did not send a close frame for oversized auth message"
        opcode, payload = frame
        assert opcode == 0x08, f"Expected close frame, got opcode={opcode:#x}"
        assert len(payload) >= 2, f"Close frame missing 2-byte status code, payload={payload!r}"
        code = struct.unpack(">H", payload[:2])[0]
        assert code == 1009, f"Expected close code 1009, got {code}"
    finally:
        sock.close()


def test_oversized_frame_rejected_with_1009():
    """A frame whose advertised payload length exceeds the server's per-frame
    cap (`MAX_FRAME_SIZE`, 16 MiB) must trigger an explicit `1009` close.

    The server inspects the extended length header before reading the payload,
    so the test only needs to send the 14-byte header advertising a huge
    length, not the megabytes themselves. Before the fix, this path returned
    `frame.valid = false` without flagging the oversize condition; the main
    loop then terminated the session silently, and the client saw the
    standard `1000 Session ended` close. The contract is now `1009` so
    clients/tests can distinguish oversized messages from a graceful exit.
    """
    sock = _open_ws(instance.ip_address, 8123)
    try:
        # Frame header: FIN | text opcode, masked, extended 8-byte length = 17 MiB.
        oversize = (16 * 1024 * 1024) + 1
        mask = secrets.token_bytes(4)
        header = bytearray()
        header.append(0x81)  # FIN | text opcode
        header.append(0x80 | 127)  # masked, extended 64-bit length follows
        header += struct.pack(">Q", oversize)
        header += mask
        sock.sendall(bytes(header))

        frame = _ws_read_frame(sock, timeout=10.0)
        assert frame is not None, "Server did not send a close frame for oversized message"
        opcode, payload = frame
        assert opcode == 0x08, f"Expected close frame, got opcode={opcode:#x}"
        assert len(payload) >= 2, f"Close frame missing 2-byte status code, payload={payload!r}"
        code = struct.unpack(">H", payload[:2])[0]
        assert code == 1009, f"Expected close code 1009, got {code}"
    finally:
        sock.close()


def test_non_auth_first_message_rejected():
    """A first frame that is valid JSON but not an auth message must trigger close 1008.

    This exercises the explicit close path in the handler when `parseAuthMessage`
    returns `false` for a well-formed but wrong-schema payload.
    """
    sock = _open_ws(instance.ip_address, 8123)
    try:
        # Valid JSON, but `type` is not `auth` — handler sends close 1008.
        _ws_send_text(sock, json.dumps({"type": "resize", "cols": 80, "rows": 24}))

        frame = _ws_read_frame(sock, timeout=10.0)
        assert frame is not None, "Server did not respond to non-auth first message"
        opcode, payload = frame
        assert opcode == 0x08, f"Expected close frame, got opcode={opcode:#x}"
        # Close payload is 2-byte code + reason; code 1008 = policy violation.
        if len(payload) >= 2:
            code = struct.unpack(">H", payload[:2])[0]
            assert code == 1008, f"Expected close code 1008, got {code}"
    finally:
        sock.close()


# Matches SGR / cursor-control sequences, OSC sequences, and NUL bytes that
# replxx interleaves throughout the PTY output stream.
ANSI_ESCAPE_RE = re.compile(rb"\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07|\x00")


def _read_pty_until(sock, timeout, marker=None):
    """Collect binary PTY frames for up to `timeout` seconds and return the
    output with ANSI escapes stripped. When `marker` is given, return as soon
    as it appears in the cleaned output. Stops early on a close frame."""
    buf = b""
    deadline = time.time() + timeout
    while time.time() < deadline:
        remaining = max(deadline - time.time(), 0.1)
        try:
            frame = _ws_read_frame(sock, timeout=remaining)
        except socket.timeout:
            break
        if frame is None:
            break
        opcode, payload = frame
        if opcode == 0x08:  # close
            break
        if opcode == 0x02:  # binary PTY data
            buf += payload
            if marker is not None and marker.encode() in ANSI_ESCAPE_RE.sub(b"", buf):
                break
    return ANSI_ESCAPE_RE.sub(b"", buf).decode(errors="replace")


def test_tab_completion_respects_session_user():
    """TAB completion in the embedded client must be fed from the session's own user.

    Suggestions used to be loaded through a separate `LocalConnection` that
    re-authenticated as the `default` user with an empty password. That broke
    completion entirely on servers where `default` has a password or does not
    exist, and otherwise leaked names of entities the web-terminal user has no
    access to. Suggestions must be loaded through the authenticated session
    itself: words for accessible entities must be completed, and words for
    inaccessible ones must not even be known to the client.
    """
    instance.query(
        "CREATE TABLE default.visible_completion_target (visible_column UInt64) ENGINE = Memory"
    )
    instance.query(
        "CREATE TABLE default.hidden_completion_target (hidden_column UInt64) ENGINE = Memory"
    )
    instance.query(
        "CREATE USER completer IDENTIFIED WITH plaintext_password BY 'completer_password'"
    )
    instance.query("GRANT SELECT ON default.visible_completion_target TO completer")

    try:
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(
                sock,
                json.dumps(
                    {
                        "type": "auth",
                        "user": "completer",
                        "password": "completer_password",
                    }
                ),
            )

            # Wait for the prompt; suggestions are loaded synchronously before
            # the embedded client shows it.
            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"no prompt from the embedded client: {output!r}"

            # The full table name can only appear if it was loaded from
            # `system.completions` through the authenticated session (either
            # TAB completion or the ghost-text hint prints it).
            _ws_send_binary(sock, b"SELECT * FROM visible_completion_ta\t")
            output = _read_pty_until(
                sock, timeout=10, marker="visible_completion_target"
            )
            assert "visible_completion_target" in output, (
                "TAB did not complete a table name the user has access to; "
                f"suggestions were not loaded. raw output: {output!r}"
            )

            # Ctrl-U clears the line.
            _ws_send_binary(sock, b"\x15")
            _read_pty_until(sock, timeout=1)

            # A table the user has no grants on is not visible in
            # `system.completions` for this user, so it must not be completed.
            # Before the fix, suggestions were loaded under the `default` user
            # and leaked names of inaccessible tables.
            _ws_send_binary(sock, b"SELECT * FROM hidden_completion_ta\t")
            output = _read_pty_until(sock, timeout=5)
            assert "hidden_completion_target" not in output, (
                "TAB completed a table name the user has no access to; "
                "suggestions were loaded under a wrong (more privileged) user. "
                f"raw output: {output!r}"
            )
        finally:
            sock.close()
    finally:
        instance.query("DROP USER IF EXISTS completer")
        instance.query("DROP TABLE IF EXISTS default.visible_completion_target")
        instance.query("DROP TABLE IF EXISTS default.hidden_completion_target")


def test_first_prompt_does_not_wait_long_for_history():
    """The first prompt waits only a few seconds for the query history of the user.

    The history seeds the autocomplete model. The embedded client used to read all of it, and to
    build the model, before the first prompt, however long this took.
    """
    password = "history_password"
    auth = json.dumps({"type": "auth", "user": "history_reader", "password": password})
    instance.query(
        f"CREATE USER history_reader IDENTIFIED WITH plaintext_password BY '{password}' "
        "SETTINGS function_sleep_max_microseconds_per_block = 0"
    )

    try:
        for _ in range(2):
            instance.query(
                "SELECT toTypeName(1) AS seeded_alias",
                user="history_reader",
                password=password,
            )
        # A query nested deeper than the default `max_parser_depth` is skipped, the others are learned.
        # Under TSan, `checkStackSize` allows 1/20 of the stack, which ends before the depth does.
        if not instance.is_built_with_thread_sanitizer():
            instance.query(
                "SELECT " + "(" * 200 + "1" + ")" * 200,
                user="history_reader",
                password=password,
                settings={"max_parser_depth": 100000},
            )
        instance.query("SYSTEM FLUSH LOGS query_log")

        # The session has run nothing yet, so the hint after `SELECT ` comes from the history. The
        # model is built in the background, and on a slow server the history can take too long to
        # read, so the text is typed again, and in a new session if that does not help.
        output = ""
        deadline = time.time() + 60
        while "toTypeName" not in output and time.time() < deadline:
            sock = _open_ws(instance.ip_address, 8123)
            try:
                _ws_send_text(sock, auth)
                output = _read_pty_until(sock, timeout=20, marker=":) ")
                assert ":) " in output, f"no prompt from the embedded client: {output!r}"
                for _ in range(10):
                    # Ctrl-U clears the line.
                    _ws_send_binary(sock, b"\x15SELECT ")
                    output = _read_pty_until(sock, timeout=1, marker="toTypeName")
                    if "toTypeName" in output:
                        break
            finally:
                sock.close()
        assert "toTypeName" in output, f"no hint from the history: {output!r}"

        # The queries are parsed and the model is built in the background: the session works while the parsing is paused.
        instance.query("SYSTEM ENABLE FAILPOINT autocomplete_pause_before_parsing_history_query")
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(sock, auth)
            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"the prompt waits for the parsing or for the model: {output!r}"
            instance.query("SYSTEM WAIT FAILPOINT autocomplete_pause_before_parsing_history_query PAUSE", timeout=20)
            _ws_send_binary(sock, b"SELECT 1234 + 1\r")
            output = _read_pty_until(sock, timeout=20, marker="1235")
            assert "1235" in output, f"the embedded client does not respond: {output!r}"
        finally:
            # The end of the session waits for the paused thread, so the failpoint is disabled first.
            instance.query("SYSTEM DISABLE FAILPOINT autocomplete_pause_before_parsing_history_query")
            sock.close()

        # The user has at least two queries in the history, so reading it takes a minute or more.
        policy_time = instance.query("SELECT now64(6)").strip()
        instance.query(
            "CREATE ROW POLICY slow_history ON system.user_query_log USING sleepEachRow(30) = 0 TO history_reader"
        )
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(sock, auth)
            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"the prompt waits for the history: {output!r}"
            assert "Cannot load data for command line autocomplete" not in output, (
                f"the stopped read is reported as a failure: {output!r}"
            )

            # The connection of the session is usable after the history query was cancelled.
            _ws_send_binary(sock, b"SELECT 1234 + 1\r")
            output = _read_pty_until(sock, timeout=20, marker="1235")
            assert "1235" in output, f"the embedded client does not respond: {output!r}"

            assert_eq_with_retry(
                instance,
                "SELECT count() FROM system.processes WHERE user = 'history_reader' AND query LIKE '%autocomplete history seed%'",
                "0",
            )
            instance.query("SYSTEM FLUSH LOGS query_log")
            stopped = instance.query(
                "SELECT count() FROM system.query_log WHERE user = 'history_reader' "
                "AND query LIKE '%autocomplete history seed%' "
                "AND errorCodeToName(exception_code) = 'QUERY_WAS_CANCELLED' "
                f"AND event_time_microseconds >= toDateTime64('{policy_time}', 6)"
            )
            assert int(stopped) > 0, "the history query was not stopped by the time limit"
        finally:
            sock.close()
    finally:
        instance.query("DROP ROW POLICY IF EXISTS slow_history ON system.user_query_log")
        instance.query("DROP USER IF EXISTS history_reader")


def test_ctrl_z_does_not_stop_server():
    """Ctrl-Z in the embedded client must not suspend the server process.

    The embedded client runs inside the server, so the "suspend" action of the
    line editor (`raise(SIGSTOP)`) would stop the whole server. It is disabled by
    the key binding, but the incremental history search (Ctrl-R) used to handle
    Ctrl-Z by itself, bypassing the binding.
    """
    sock = _open_ws(instance.ip_address, 8123)
    try:
        _ws_send_text(sock, json.dumps({"type": "auth", "user": "default", "password": ""}))
        output = _read_pty_until(sock, timeout=20, marker=":) ")
        assert ":) " in output, f"no prompt from the embedded client: {output!r}"

        # Ctrl-Z in the main loop, then Ctrl-R (history search) followed by Ctrl-Z.
        _ws_send_binary(sock, b"\x1a")
        _ws_send_binary(sock, b"\x12\x1a")
        _read_pty_until(sock, timeout=1)

        response = instance.http_request("ping", method="GET", timeout=10)
        assert response.status_code == 200

        # The session is still usable: Ctrl-U clears the line, then run a query.
        _ws_send_binary(sock, b"\x15SELECT 1234 + 1\r")
        output = _read_pty_until(sock, timeout=10, marker="1235")
        assert "1235" in output, f"the embedded client does not respond: {output!r}"
    finally:
        sock.close()


def test_session_keeps_user_settings():
    """The embedded client must keep the settings of the authenticated user.

    It used to replace the session settings with default values, dropping
    everything that comes from the user's profiles, roles and
    `CREATE USER ... SETTINGS`, so a `readonly` user got write access and
    resource limits were removed. Settings sent along with a query must also
    be checked against the constraints.
    """
    instance.query(
        "CREATE USER restricted_terminal_user IDENTIFIED WITH plaintext_password BY 'restricted_password' "
        "SETTINGS readonly = 1, max_memory_usage = 5000000 CONST"
    )

    try:
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(
                sock,
                json.dumps(
                    {
                        "type": "auth",
                        "user": "restricted_terminal_user",
                        "password": "restricted_password",
                    }
                ),
            )

            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"no prompt from the embedded client: {output!r}"

            _ws_send_binary(
                sock,
                b"SELECT concat('settings_', getSetting('readonly')::String, '_', getSetting('max_memory_usage')::String) FORMAT TSV\r",
            )
            output = _read_pty_until(sock, timeout=10, marker="settings_1_5000000\r\n")
            assert "settings_1_5000000\r\n" in output, (
                f"the session settings of the user were not preserved: {output!r}"
            )

            # Wait for the next prompt: while a query runs, the client reads the
            # keyboard (to toggle the progress table) and would swallow the next query.
            if ":) " not in output.split("settings_1_5000000\r\n", 1)[1]:
                output = _read_pty_until(sock, timeout=10, marker=":) ")
                assert ":) " in output, f"no prompt after the first query: {output!r}"

            _ws_send_binary(sock, b"SELECT 'bypassed' SETTINGS readonly = 0 FORMAT TSV\r")
            output = _read_pty_until(sock, timeout=10, marker="READONLY")
            assert "READONLY" in output and "bypassed\r\n" not in output, (
                f"changing `readonly` in the query was not rejected: {output!r}"
            )
        finally:
            sock.close()
    finally:
        instance.query("DROP USER IF EXISTS restricted_terminal_user")


def _run_in_terminal(sock, statement, marker):
    """Send one statement to the embedded client and wait until `marker` and the next prompt are shown."""
    _ws_send_binary(sock, statement.encode() + b"\r")
    output = _read_pty_until(sock, timeout=10, marker=marker)
    assert marker in output, f"no {marker!r} in the output of {statement!r}: {output!r}"
    # While a query runs, the client reads the keyboard and would swallow the next statement.
    if ":) " not in output.split(marker, 1)[1]:
        prompt = _read_pty_until(sock, timeout=10, marker=":) ")
        assert ":) " in prompt, f"no prompt after {statement!r}: {output + prompt!r}"
        output += prompt
    return output


def test_session_settings_follow_server_side_changes():
    """The settings that the server changes in the session must be kept by the embedded client.

    The client used to restore its own copy of the settings after each query, so after
    `EXECUTE AS` the later queries ran with the target user but the caller's settings
    (no `readonly`), and `SET profile` had no effect. The settings of a single query must
    still not stay in the session.
    """
    password = "caller_password"
    instance.query(
        "CREATE TABLE default.execute_as_terminal_t (x UInt8) ENGINE = MergeTree ORDER BY x"
    )
    instance.query(
        "CREATE USER terminal_ro_target IDENTIFIED WITH no_password SETTINGS readonly = 1, max_ast_elements = 48888"
    )
    instance.query(
        "GRANT SELECT, INSERT ON default.execute_as_terminal_t TO terminal_ro_target"
    )
    instance.query(
        f"CREATE USER terminal_caller IDENTIFIED WITH plaintext_password BY '{password}' SETTINGS max_ast_elements = 49999"
    )
    instance.query("GRANT IMPERSONATE ON terminal_ro_target TO terminal_caller")
    instance.query(
        "CREATE SETTINGS PROFILE terminal_profile SETTINGS max_query_size = 123457"
    )

    try:
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(
                sock,
                json.dumps(
                    {"type": "auth", "user": "terminal_caller", "password": password}
                ),
            )
            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"no prompt from the embedded client: {output!r}"

            # The settings of a single query are not kept, the ones of `SET` are.
            _run_in_terminal(sock, "SET max_ast_depth = 900", "Ok.")
            _run_in_terminal(
                sock,
                "SELECT concat('isolation_', getSetting('max_ast_depth')::String) SETTINGS max_ast_depth = 800 FORMAT TSV",
                "isolation_800\r\n",
            )
            _run_in_terminal(
                sock,
                "SELECT concat('kept_', getSetting('max_ast_depth')::String) FORMAT TSV",
                "kept_900\r\n",
            )

            _run_in_terminal(sock, "SET profile = 'terminal_profile'", "Ok.")
            _run_in_terminal(
                sock,
                "SELECT concat('profile_', getSetting('max_query_size')::String) FORMAT TSV",
                "profile_123457\r\n",
            )

            # The logs are sent with the level from the settings of the query.
            _run_in_terminal(
                sock,
                "SELECT 'logs_marker' SETTINGS send_logs_level = 'debug' FORMAT TSV",
                "executeQuery",
            )
            # Only the logs of the sources that match the regexp of the query are sent.
            output = _run_in_terminal(
                sock,
                "SELECT 'regexp_marker' SETTINGS send_logs_level = 'debug', send_logs_source_regexp = '^nonexistent_source$' FORMAT TSV",
                "regexp_marker\r\n",
            )
            assert "executeQuery" not in output, output

            _run_in_terminal(sock, "EXECUTE AS terminal_ro_target", "Ok.")
            _run_in_terminal(
                sock,
                "SELECT concat('target_', currentUser(), '_', getSetting('readonly')::String, '_', getSetting('max_ast_elements')::String) FORMAT TSV",
                "target_terminal_ro_target_1_48888\r\n",
            )
            _run_in_terminal(
                sock, "INSERT INTO default.execute_as_terminal_t VALUES (1)", "READONLY"
            )
        finally:
            sock.close()

        assert (
            instance.query("SELECT count() FROM default.execute_as_terminal_t") == "0\n"
        )

        # The same statements over the native protocol.
        assert (
            instance.query(
                "EXECUTE AS terminal_ro_target; SELECT currentUser(), getSetting('readonly'), getSetting('max_ast_elements')",
                user="terminal_caller",
                password=password,
            )
            == "terminal_ro_target\t1\t48888\n"
        )
        assert "READONLY" in instance.query_and_get_error(
            "EXECUTE AS terminal_ro_target; INSERT INTO default.execute_as_terminal_t VALUES (1)",
            user="terminal_caller",
            password=password,
        )
        assert (
            instance.query(
                "SET profile = 'terminal_profile'; SELECT getSetting('max_query_size')",
                user="terminal_caller",
                password=password,
            )
            == "123457\n"
        )
    finally:
        instance.query("DROP TABLE IF EXISTS default.execute_as_terminal_t")
        instance.query("DROP USER IF EXISTS terminal_ro_target, terminal_caller")
        instance.query("DROP SETTINGS PROFILE IF EXISTS terminal_profile")


def test_insert_data_expressions_follow_the_session():
    """With `async_insert = 0` the embedded client evaluates the expressions in the data of an
    `INSERT` itself, so they must run with the user, the roles and the current database that
    `EXECUTE AS`, `SET ROLE` and `USE` gave the session.
    """
    password = "values_caller_password"
    for query in [
        "CREATE DATABASE terminal_values_db",
        "CREATE TABLE terminal_values_db.in_db (x UInt8) ENGINE = MergeTree ORDER BY x",
        "INSERT INTO terminal_values_db.in_db VALUES (1), (2)",
        "CREATE TABLE default.terminal_values_role_t (x UInt8) ENGINE = MergeTree ORDER BY x",
        "INSERT INTO default.terminal_values_role_t VALUES (1), (2), (3)",
        "CREATE TABLE default.terminal_values_target_t (x UInt8) ENGINE = MergeTree ORDER BY x",
        "INSERT INTO default.terminal_values_target_t VALUES (1), (2), (3), (4)",
        "CREATE TABLE default.terminal_values_log (tag String, who String, n UInt64) ENGINE = MergeTree ORDER BY tag",
        "CREATE ROLE terminal_values_role",
        "GRANT SELECT ON default.terminal_values_role_t TO terminal_values_role",
        f"CREATE USER terminal_values_caller IDENTIFIED WITH plaintext_password BY '{password}'",
        "GRANT terminal_values_role TO terminal_values_caller",
        "SET DEFAULT ROLE NONE TO terminal_values_caller",
        "GRANT INSERT ON default.terminal_values_log TO terminal_values_caller",
        "GRANT SELECT ON terminal_values_db.in_db TO terminal_values_caller",
        "CREATE USER terminal_values_target IDENTIFIED WITH no_password",
        "GRANT INSERT ON default.terminal_values_log TO terminal_values_target",
        "GRANT SELECT ON default.terminal_values_target_t TO terminal_values_target",
        "GRANT IMPERSONATE ON terminal_values_target TO terminal_values_caller",
    ]:
        instance.query(query)

    try:
        sock = _open_ws(instance.ip_address, 8123)
        try:
            _ws_send_text(
                sock,
                json.dumps(
                    {
                        "type": "auth",
                        "user": "terminal_values_caller",
                        "password": password,
                    }
                ),
            )
            output = _read_pty_until(sock, timeout=20, marker=":) ")
            assert ":) " in output, f"no prompt from the embedded client: {output!r}"

            for statement in [
                # With `async_insert`, the server evaluates the data of an `INSERT`, not the client.
                "SET async_insert = 0",
                "SET ROLE terminal_values_role",
                "INSERT INTO default.terminal_values_log VALUES ('role', 'caller', (SELECT count() FROM default.terminal_values_role_t))",
                "USE terminal_values_db",
                "INSERT INTO default.terminal_values_log VALUES ('database', 'caller', (SELECT count() FROM in_db))",
                "EXECUTE AS terminal_values_target",
                "INSERT INTO default.terminal_values_log VALUES ('user', currentUser(), (SELECT count() FROM default.terminal_values_target_t))",
            ]:
                # The client prints "Ok." also before the exception of a refused statement.
                output = _run_in_terminal(sock, statement, "Ok.")
                assert "Received exception" not in output, f"{statement!r}: {output!r}"
        finally:
            sock.close()

        assert (
            instance.query(
                "SELECT tag, who, n FROM default.terminal_values_log ORDER BY tag"
            )
            == "database\tcaller\t2\nrole\tcaller\t3\nuser\tterminal_values_target\t4\n"
        )
    finally:
        instance.query(
            "DROP TABLE IF EXISTS default.terminal_values_log, default.terminal_values_role_t, default.terminal_values_target_t"
        )
        instance.query("DROP DATABASE IF EXISTS terminal_values_db")
        instance.query(
            "DROP USER IF EXISTS terminal_values_caller, terminal_values_target"
        )
        instance.query("DROP ROLE IF EXISTS terminal_values_role")
