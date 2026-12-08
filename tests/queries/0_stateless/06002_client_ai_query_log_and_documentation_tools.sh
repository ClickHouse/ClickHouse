#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.
#
# `read_query_log` and `consult_documentation` of the agent of the client, driven by a mock
# OpenAI-compatible provider as in 05136 and 05137. Each must do what its description promises
# the model (`src/Client/AI/AIAgentTools.cpp`, lines 147-159 and 217-221): the query log
# comes back with the *name* of the error of a query that failed and not its text, `only_errors`
# leaves the failed ones only, and a lookup of a name that has no documentation says so and
# offers the names of similar entities.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-test` shows this file when the test fails, and names it after the test case.
export AI_DEBUG_LOG="$CLICKHOUSE_TMP/$(basename "${BASH_SOURCE[0]}").debuglog"

python3 - <<'PY'
import json, os, pty, select, shlex, signal, threading
from http.server import BaseHTTPRequestHandler, HTTPServer

DONE = "MOCK-DONE"
# One tool call per step of the mock provider. The `limit` of the first call is above the
# documented maximum of 100, which the tool clamps.
PLAN = [("errors", "read_query_log", {"limit": 500, "only_errors": True}),
        ("recent", "read_query_log", {"limit": 5}),
        ("doc", "consult_documentation", {"name": "quantileTiming"}),
        ("nodoc", "consult_documentation", {"name": "quantileTimingg"})]
last = {}
seen = []

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        last["request"] = request
        # The number of tool results in the history is the number of calls already made.
        step = sum(1 for m in request["messages"] if m.get("role") == "tool")
        call = PLAN[step] if step < len(PLAN) else None
        message = {"role": "assistant", "content": None if call else DONE}
        if call:
            message["tool_calls"] = [{"id": "call_" + call[0], "type": "function",
                "function": {"name": call[1], "arguments": json.dumps(call[2])}}]
        body = json.dumps({"id": "1", "object": "chat.completion", "created": 1, "model": "gpt-4o",
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}, "choices": [
            {"index": 0, "message": message, "finish_reason": "tool_calls" if call else "stop"}]}).encode()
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

def main():
    signal.alarm(120)  # Nothing below waits for the client or for the model without a bound.
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    # `clickhouse-local` writes the query log only when configured, and the interval must not
    # expire here: the tool returns what the explicit flush put there. `--tmp` of
    # `CLICKHOUSE_LOCAL` gives every run a query log of its own.
    config = os.path.join(os.environ["CLICKHOUSE_TMP"], os.environ["CLICKHOUSE_DATABASE"] + ".xml")
    open(config, "w").write(
        "<clickhouse><query_log><database>system</database><table>query_log</table>"
        "<flush_interval_milliseconds>600000</flush_interval_milliseconds></query_log>"
        "<ai><provider>openai</provider><api_key>mock-key</api_key>"
        f"<base_url>http://127.0.0.1:{server.server_port}/v1</base_url>"
        f"<model>gpt-4o</model><max_steps>{len(PLAN) + 2}</max_steps></ai></clickhouse>")
    base = shlex.split(os.environ["CLICKHOUSE_LOCAL"])
    child, master = pty.fork()
    if child == 0:
        os.environ["TERM"] = "xterm"
        # A key in the environment would take precedence over the configured mock provider.
        for key in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"): os.environ.pop(key, None)
        # The suggestion query is logged unmarked and can fail, which would come back as a
        # failed query of the user, so it is disabled.
        os.execv(base[0], base + ["--config-file", config, "--history_file=/dev/null", "--disable_suggestion"])
    try:
        read_until(master, lambda o: ":)" in o)
        # Each statement waits until the client has printed as many timing lines as statements
        # were submitted - one per query, a failed one included - and not for one line of its own,
        # which the leftovers of the previous statement match right away. `replxx` submits what is
        # buffered when it starts reading as one statement: a line typed early merges into the `?`.
        for done, text in enumerate(("SELECT 42", "SELECT no_such_column_06002", "SYSTEM FLUSH LOGS query_log"), 1):
            os.write(master, text.encode() + b"\n")
            read_until(master, lambda o, n=done: o.count("Elapsed:") >= n)
        os.write(master, b"? what did I run\n")
        read_until(master, lambda o: DONE in o)
        answers = {m["tool_call_id"]: str(m["content"]) for m in last["request"]["messages"] if m.get("role") == "tool"}
    finally:
        open(os.environ["AI_DEBUG_LOG"], "a").write("".join(seen))
        # Closing the terminal ends the client: having answered it is still in AI-chat mode.
        os.close(master)
        server.shutdown()
        os.waitpid(child, 0)
    # What each call showed the model, out of its wrapper; a header line of columns, then rows.
    shown = {name: json.loads(answers["call_" + name])["result"] for name, _, _ in PLAN}
    failed = shown["errors"].splitlines()
    print("only_errors_rows:", len(failed) - 1)
    print("only_errors_error:", failed[1].split("\t")[5])
    print("recent_holds_the_successful_query:", "yes" if "SELECT 42" in shown["recent"] else "no")
    print("documentation_of_an_exact_name:", shown["doc"].splitlines()[0])
    unknown = shown["nodoc"].splitlines()
    print("documentation_of_an_unknown_name:", unknown[0])
    print("the_nearest_name_offered:", unknown[2].split("\t")[0])
main()
PY
