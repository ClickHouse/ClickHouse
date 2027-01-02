#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.
#
# A reply of the model that reached the limit of the output after a complete tool call. The
# OpenAI Responses API returns such a reply as `incomplete` with the complete call in it and the
# cut one marked, and the SDK of the client reports it as a reply that ends in tool calls. The
# agent must not take the complete call for all that the model asked for: nothing of the reply
# is run or kept, the model is told that the reply was cut off, and it is asked again. A mock
# of the Responses API is the provider, as a mock of Chat Completions is in 06314, where a reply
# without a complete call is covered.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-test` shows this file when the test fails, and names it after the test case.
export AI_DEBUG_LOG="$CLICKHOUSE_TMP/$(basename "${BASH_SOURCE[0]}").debuglog"

python3 - <<'PY'
import json, os, pty, select, shlex, signal, threading
from http.server import BaseHTTPRequestHandler, HTTPServer

DONE = "MOCK-DONE"
MARKER = "THE-CALL-OF-THE-CUT-OFF-REPLY-WAS-RUN"

seen = []
requests = []

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        requests.append(request)
        if len(requests) == 1:
            # The first call is complete and would run without a confirmation. The second one is
            # where the output ended: a statement without its end.
            response = {"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"}, "output": [
                {"type": "function_call", "id": "fc_1", "call_id": "call_1", "status": "completed",
                 "name": "run_readonly_query", "arguments": json.dumps({"query": f"SELECT '{MARKER}'"})},
                {"type": "function_call", "id": "fc_2", "call_id": "call_2", "status": "incomplete",
                 "name": "run_query", "arguments": '{"query": "CREATE HANDLER page URL \'/page\' AS SELECT $html$<!DOCTYPE html'}]}
        else:
            response = {"status": "completed", "incomplete_details": None, "output": [
                {"type": "message", "role": "assistant", "status": "completed",
                 "content": [{"type": "output_text", "text": DONE}]}]}
        response.update({"id": f"resp_{len(requests)}", "object": "response", "model": "gpt-4o",
                         "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}})
        body = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass

def read_until(master, predicate):
    """Read the terminal of the client into `seen` until `predicate` holds on all of it."""
    while not predicate("".join(seen)):
        if not select.select([master], [], [], 0.3)[0]: continue
        try:
            chunk = os.read(master, 65536)
        except OSError:  # The client is gone, and its terminal with it.
            break
        if not chunk: break
        seen.append(chunk.decode(errors="replace"))
    return "".join(seen)

def timed_out(signum, frame):
    raise TimeoutError("the test waited too long; the terminal of the client is in the debug log")

def main():
    # Nothing below waits for the client or for the model without a bound. The alarm is an
    # exception, so that what the client has printed by then is saved for the report.
    signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(180)
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    config = os.path.join(os.environ["CLICKHOUSE_TMP"], os.environ["CLICKHOUSE_DATABASE"] + ".xml")
    open(config, "w").write(
        "<clickhouse><ai><provider>openai</provider><api>responses</api><api_key>mock-key</api_key>"
        f"<base_url>http://127.0.0.1:{server.server_port}/v1</base_url>"
        "<model>gpt-4o</model><max_tokens>5000</max_tokens></ai></clickhouse>")
    base = shlex.split(os.environ["CLICKHOUSE_LOCAL"])
    child, master = pty.fork()
    if child == 0:
        os.environ["TERM"] = "xterm"
        # A key in the environment would take precedence over the configured mock provider.
        for key in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"): os.environ.pop(key, None)
        os.execv(base[0], base + ["--config-file", config, "--history_file=/dev/null", "--disable_suggestion"])
    try:
        read_until(master, lambda o: ":)" in o)
        os.write(master, b"? build the application\n")
        output = read_until(master, lambda o: DONE in o)
    finally:
        open(os.environ["AI_DEBUG_LOG"], "a").write("".join(seen))
        # Closing the terminal ends the client: having answered it is still in AI-chat mode.
        os.close(master)
        server.shutdown()
        os.waitpid(child, 0)

    print("the calls of the model:", len(requests))
    print("the complete call of the cut off reply was not run:", "yes" if MARKER not in output else "no")
    print("the user is told:", "yes" if "was cut off at the limit of 5000 output tokens" in output else "no")
    print("the model is told:", "yes" if "was cut off and discarded" in requests[1]["instructions"] else "no")
    print("it was not told before:", "yes" if "was cut off and discarded" not in requests[0]["instructions"] else "no")
    # The conversation of the second call: the question, and nothing of the reply that was cut off.
    print("the conversation after the cut off reply:", [item.get("type", item.get("role")) for item in requests[1]["input"]])
main()
PY
