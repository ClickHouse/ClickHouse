import base64
import http.server
import json
from typing import List

GOOD_PASSWORD = "good_password"
USER_RESPONSES = {
    "test_user_1": {"settings": {"auth_user": "'test_user'", "auth_num": "UInt64_15"}},
    "test_user_2": {},
    "test_user_3": "",
    "test_user_4": "not json string",
}
# `profile` is not a setting, so it is never in `query_log.Settings`: keep these out of `USER_RESPONSES`.
PROFILE_USER_RESPONSES = {
    "profile_user": {"settings": {"profile": "auth_profile"}},
    "profile_and_value_user": {
        "settings": {"profile": "auth_profile", "max_threads": "7"}
    },
    "bounded_profile_user": {
        "settings": {"profile": "auth_profile_bounded", "max_threads": "7"}
    },
    "quoted_profile_user": {"settings": {"profile": "'auth_profile'"}},
    "profile_and_readonly_user": {
        "settings": {"profile": "auth_profile", "readonly": "1"}
    },
    "unknown_profile_user": {"settings": {"profile": "no_such_auth_profile"}},
    "spaced_quoted_profile_user": {"settings": {"profile": " 'auth_profile' "}},
    "unclosed_quote_profile_user": {
        "settings": {"profile": "'no_such_quoted_auth_profile"}
    },
}
# A value that cannot be converted rejects the login.
BAD_VALUE_USER_RESPONSES = {
    "bad_value_and_readonly_user": {
        "settings": {"max_threads": "abc", "readonly": "1"}
    },
    "bad_unknown_setting_user": {
        "settings": {"max_threads": "3", "readonly": "1", "zzz_unknown_bad": "UInt64_x"}
    },
    "null_value_user": {"settings": {"auth_value": None, "readonly": "1"}},
    "array_value_user": {"settings": {"auth_value": [1], "readonly": "1"}},
}
# Custom settings take JSON strings, numbers and booleans; a string in the dump format is decoded, as before.
# Each setting maps to its JSON value and its dump in `system.query_log`.
JSON_VALUES_USER = "json_values_user"
JSON_VALUES = {
    "auth_str": ("text", "'text'"),
    "auth_int": (100, "Int64_100"),
    "auth_signed": (-100, "Int64_-100"),
    "auth_int_min": (-(1 << 63), "Int64_-9223372036854775808"),
    "auth_uint_max": ((1 << 64) - 1, "UInt64_18446744073709551615"),
    "auth_float": (100.1, "Float64_100.1"),
    "auth_bool": (True, "Bool_1"),
    "auth_dump_str": ("'text'", "'text'"),
    "auth_dump_num": ("UInt64_15", "UInt64_15"),
    "auth_dump_array": ("Array_[Int64_1, Int64_2]", "Array_[Int64_1, Int64_2]"),
    "auth_quoted_dump": ("'UInt64_15'", "'UInt64_15'"),
}
# The responses to this user start with an interim `103 Early Hints` response.
EARLY_HINTS_USER = "early_hints_user"
# The client rejects the first response to each user with this prefix.
RETRY_USER = "retry_user"
# The server accepts this user with an empty password.
EMPTY_PASSWORD_USER = "empty_password_user"
# One more than the client accepts before the final response.
TOO_MANY_INTERIM_RESPONSES = 101
# The server accepts only this exact pair for this user. The ClickHouse user `prefix_user:segment` with
# the password `secret` would be sent as the same credentials.
PREFIX_USER = "prefix_user"
PREFIX_USER_PASSWORD = "segment:secret"


class RequestHandler(http.server.BaseHTTPRequestHandler):
    # Keeps the connections alive, so that the client reuses them.
    protocol_version = "HTTP/1.1"
    retry_users_seen = set()
    basic_auth_requests = 0

    @classmethod
    def decode_basic(cls, data: bytes) -> List[str]:
        decoded_data = base64.b64decode(data).decode("utf-8")
        return decoded_data.split(":", 1)

    def do_AUTHHEAD(self):
        self.send_response(http.HTTPStatus.UNAUTHORIZED)
        self.send_header("WWW-Authenticate", 'Basic realm="Test"')
        self.send_header("Content-type", "text/html")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_ACCESS_GRANTED(self, user: str) -> None:
        self.send_response(http.HTTPStatus.OK)
        response = {
            **USER_RESPONSES,
            **PROFILE_USER_RESPONSES,
            **BAD_VALUE_USER_RESPONSES,
            JSON_VALUES_USER: {
                "settings": {
                    **{key: value for key, (value, _) in JSON_VALUES.items()},
                    "max_threads": 4,
                    "optimize_move_to_prewhere": False,
                }
            },
        }.get(user)

        if isinstance(response, dict):
            body = json.dumps(response)
        else:
            body = response or ""

        body_raw = body.encode("utf-8")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body_raw)))
        self.end_headers()
        self.wfile.write(body_raw)

    def do_GET(self):
        if self.path == "/health":
            self.send_response(http.HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"OK")

        elif self.path == "/basic_auth_requests":
            body = str(RequestHandler.basic_auth_requests).encode("utf-8")
            self.send_response(http.HTTPStatus.OK)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        elif self.path == "/basic_auth":
            RequestHandler.basic_auth_requests += 1
            auth_header = self.headers.get("Authorization")

            if auth_header is None:
                self.do_AUTHHEAD()
                return

            auth_scheme, data = auth_header.split(" ", 1)

            if auth_scheme != "Basic":
                print(auth_scheme)
                self.do_AUTHHEAD()
                return

            user_name, password = self.decode_basic(data)
            if user_name.startswith(RETRY_USER):
                if user_name not in RequestHandler.retry_users_seen:
                    RequestHandler.retry_users_seen.add(user_name)
                    self.wfile.write(
                        b"HTTP/1.1 103 Early Hints\r\n\r\n" * TOO_MANY_INTERIM_RESPONSES
                    )
                    self.close_connection = True
                    return

            if user_name == EARLY_HINTS_USER:
                self.wfile.write(
                    b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n"
                )
                self.wfile.flush()

            if (
                password == GOOD_PASSWORD
                or (user_name == EMPTY_PASSWORD_USER and password == "")
                or (user_name, password) == (PREFIX_USER, PREFIX_USER_PASSWORD)
            ):
                self.do_ACCESS_GRANTED(user_name)
            elif self.headers.get("Custom-Header") == "ok" and not self.headers.get(
                "User-Agent"
            ):
                self.do_ACCESS_GRANTED(user_name)
            else:
                self.do_AUTHHEAD()

        else:
            self.send_error(http.HTTPStatus.NOT_FOUND)


if __name__ == "__main__":
    httpd = http.server.ThreadingHTTPServer(
        (
            "0.0.0.0",
            8000,
        ),
        RequestHandler,
    )
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()
