#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.
#
# The skills of the AI agent of the client (`src/Client/AI/AISkills.h`), driven by a mock
# OpenAI-compatible provider as in 06002:
# - a skill is a `SKILL.md` file: the built-in ones are embedded into the binary, the ones of the
#   user are read from a directory, and a file that is not a skill is reported with its path;
# - the model is offered the `use_skill` tool, whose description lists the skills, and gets the
#   instructions of a skill as the result of a call;
# - the statements of the built-in `web-app` skill do what the skill says in `clickhouse-local`:
#   the HTTP interface is started and the handlers serve a page and its data;
# - a reply of the model that is cut off at the limit of the output is discarded, not run.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-test` shows this file when the test fails, and names it after the test case.
export AI_DEBUG_LOG="$CLICKHOUSE_TMP/$(basename "${BASH_SOURCE[0]}").debuglog"

python3 - <<'PY'
import json, os, pty, re, select, shlex, shutil, signal, threading, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

DONE = "MOCK-DONE"
CUT_OFF_QUERY_MARKER = "THE-CUT-OFF-REPLY-WAS-RUN"
PAGE_MARKER = "THE PAGE OF THE SKILLS TEST"

# What the `web-app` skill tells the model to do, in one confirmed call: the HTTP interface of
# `clickhouse-local`, a data handler with a parameter, and the page as a heredoc. The script of
# the page has what a script has and a statement of SQL must not be split or unescaped at:
# semicolons, quotes, a backslash, `${...}`.
SCRIPT = """const a = "x;y" + 'z\\n'; fetch(`/skills_app/api/total?param_from=${1 + 1}`);"""
APP = """SYSTEM START LISTEN HTTP;
CREATE DATABASE skills_app;
CREATE TABLE skills_app.t (x UInt32) ENGINE = Memory;
INSERT INTO skills_app.t VALUES (1), (2), (3);
CREATE HANDLER skills_app_api URL '/skills_app/api/total' AS
SELECT sum(x) AS total FROM skills_app.t WHERE x >= {from:UInt32} FORMAT JSON;
CREATE HANDLER skills_app_page URL '/skills_app' AS SELECT $html$<!DOCTYPE html>
<html><body><script>""" + SCRIPT + """</script>""" + PAGE_MARKER + """</body></html>
$html$
FORMAT RawBLOB SETTINGS http_response_headers = {'Content-Type': 'text/html; charset=UTF-8'}"""

# One tool call per step of the mock provider, for the question that builds the application.
BUILD = [("builtin", "use_skill", {"name": "web-app"}),
         ("custom", "use_skill", {"name": "weekly-report"}),
         ("unknown", "use_skill", {"name": "no-such-skill"}),
         ("app", "run_query", {"query": APP}),
         ("port", "run_query", {"query": "SELECT getServerPort('http_port')"})]

# A skill of the user. Its frontmatter is written the ways such a block is written: a quoted
# value, a value folded over several lines, a comment, and keys that other tools read.
CUSTOM_SKILL = """---
# The skill of the test.
name: "weekly-report"
description: >
  Write the weekly report.
  Use it for the "weekly numbers".
allowed-tools: Read, Grep
metadata:
  author: somebody
  version: 3
---

# The weekly report

1. Take the numbers of the last week.
2. Say `done`.
"""

BROKEN_SKILL = "---\nname: broken\n---\n\nInstructions without a description.\n"

OVERRIDING_SKILL = "---\ndescription: A skill of the user in place of the built-in one.\n---\n\nThe instructions of the user.\n"

seen = []
requests = []

def system_prompt(request):
    return "\n".join(str(m.get("content")) for m in request["messages"] if m.get("role") in ("system", "developer"))

def reply(request):
    """What the mock model answers: (text, tool call, finish reason)."""
    messages = request["messages"]
    last_question = max(i for i, m in enumerate(messages) if m.get("role") == "user")
    question = str(messages[last_question].get("content"))
    step = sum(1 for m in messages[last_question:] if m.get("role") == "tool")
    if "build" in question:
        return (None, BUILD[step], "tool_calls") if step < len(BUILD) else (DONE, None, "stop")
    if "always" in question:
        return ("PARTIAL", None, "length")
    # The reply is cut off once: a complete call comes with it, which must not be run.
    if "was cut off and discarded" not in system_prompt(request):
        return (None, ("cut", "run_readonly_query", {"query": f"SELECT '{CUT_OFF_QUERY_MARKER}'"}), "length")
    return (DONE, None, "stop")

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        requests.append(request)
        text, call, finish_reason = reply(request)
        message = {"role": "assistant", "content": text}
        if call:
            message["tool_calls"] = [{"id": "call_" + call[0], "type": "function",
                "function": {"name": call[1], "arguments": json.dumps(call[2])}}]
        body = json.dumps({"id": "1", "object": "chat.completion", "created": 1, "model": "gpt-4o",
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}, "choices": [
            {"index": 0, "message": message, "finish_reason": finish_reason}]}).encode()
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

def write_skill(directory, name, text):
    os.makedirs(os.path.join(directory, name))
    open(os.path.join(directory, name, "SKILL.md"), "w").write(text)

def start_client(server, skills_directory):
    config = os.path.join(os.environ["CLICKHOUSE_TMP"], os.environ["CLICKHOUSE_DATABASE"] + ".xml")
    open(config, "w").write(
        "<clickhouse><ai><provider>openai</provider><api_key>mock-key</api_key>"
        f"<base_url>http://127.0.0.1:{server.server_port}/v1</base_url>"
        f"<model>gpt-4o</model><max_tokens>5000</max_tokens><skills_path>{skills_directory}</skills_path></ai></clickhouse>")
    base = shlex.split(os.environ["CLICKHOUSE_LOCAL"])
    child, master = pty.fork()
    if child == 0:
        os.environ["TERM"] = "xterm"
        # A key in the environment would take precedence over the configured mock provider.
        for key in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY"): os.environ.pop(key, None)
        # The port of the HTTP interface is assigned by the system, so that the copies of the
        # test that run in parallel do not meet.
        os.execv(base[0], base + ["--config-file", config, "--history_file=/dev/null", "--disable_suggestion",
                                  "--listen_host", "127.0.0.1", "--http_port", "0"])
    read_until(master, lambda o: ":)" in o)
    return child, master

def stop_client(child, master):
    open(os.environ["AI_DEBUG_LOG"], "a").write("".join(seen))
    # Closing the terminal ends the client: having answered it is still in AI-chat mode.
    os.close(master)
    os.waitpid(child, 0)

def http_get(port, path):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=60) as response:
        return response.status, response.headers.get("Content-Type"), response.read().decode()

def timed_out(signum, frame):
    raise TimeoutError("the test waited too long; the terminal of the client is in the debug log")

def main():
    # Nothing below waits for the client or for the model without a bound. The alarm is an
    # exception, so that what the client has printed by then is saved for the report.
    signal.signal(signal.SIGALRM, timed_out)
    signal.alarm(150)
    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    skills = os.path.join(os.environ["CLICKHOUSE_TMP"], os.environ["CLICKHOUSE_DATABASE"] + "_skills")
    shutil.rmtree(skills, ignore_errors=True)
    write_skill(skills, "weekly-report", CUSTOM_SKILL)
    write_skill(skills, "broken", BROKEN_SKILL)
    # What is not a directory with a `SKILL.md` file is not looked at.
    os.makedirs(os.path.join(skills, "notes"))
    open(os.path.join(skills, "README.md"), "w").write("Not a skill.\n")

    child, master = start_client(server, skills)
    try:
        # A file that is not a skill is an error with its path, and no question is sent.
        os.write(master, b"? first\n")
        # The whole line of the error: the prompt of the AI mode comes after it.
        output = read_until(master, lambda o: re.search(r"Cannot load the skill[^\r\n]*[\r\n][\s\S]*:\?", o))
        error = re.search(r"Cannot load the skill[^\r\n]*", output).group(0)
        print("a file that is not a skill:", re.sub(r" \(version [^)]*\)", "", error.replace(skills, "SKILLS")))
        print("the model was not called:", "yes" if not requests else "no")

        # Without it, the agent starts: the next question is not refused.
        shutil.rmtree(os.path.join(skills, "broken"))
        os.write(master, b"build the application\n")
        for confirmed in (1, 2):
            read_until(master, lambda o, n=confirmed: o.count("Run this query? [Y/n]") >= n)
            os.write(master, b"y\n")
        read_until(master, lambda o: DONE in o)

        request = requests[-1]
        tool = next(t["function"] for t in request["tools"] if t["function"]["name"] == "use_skill")
        print("the tool lists the built-in skill:", "yes" if "\n- web-app: Build a web application" in tool["description"] else "no")
        print("the tool lists the skill of the user:",
              "yes" if '\n- weekly-report: Write the weekly report. Use it for the "weekly numbers".' in tool["description"] else "no")
        print("the names of the skills:", tool["parameters"]["properties"]["name"]["enum"])
        prompt = system_prompt(request)
        print("the model is told where it runs:", "yes" if "You are running in `clickhouse-local`" in prompt else "no")
        print("the model is told the limit of a reply:", "yes" if "limited to 5000 output tokens" in prompt else "no")

        answers = {m["tool_call_id"]: json.loads(m["content"]) for m in request["messages"] if m.get("role") == "tool"}
        builtin = answers["call_builtin"]["result"]
        print("the instructions of the built-in skill:", builtin.splitlines()[0])
        print("they say how the application is served:",
              "yes" if all(part in builtin for part in ("CREATE HANDLER", "SYSTEM START LISTEN HTTP", "$html$", "FORMAT RawBLOB")) else "no")
        print("the instructions of the skill of the user:", json.dumps(answers["call_custom"]["result"]))
        print("a skill that does not exist:", json.dumps(answers["call_unknown"]))

        # The application of the statements above is served by this `clickhouse-local`.
        port = re.findall(r"\b(\d{4,5})\b", answers["call_port"]["result"])[-1]
        status, content_type, page = http_get(port, "/skills_app")
        print("the page:", status, content_type, "yes" if PAGE_MARKER in page and "$html$" not in page else "no")
        print("the script of the page is as it was written:", "yes" if f"<script>{SCRIPT}</script>" in page else "no")
        status, content_type, data = http_get(port, "/skills_app/api/total?param_from=2")
        print("the data:", status, json.loads(data)["data"])

        # A reply that is cut off at the limit of the output: its tool call is not run, the model
        # is told, and it answers again.
        before = len(requests)
        os.write(master, b"cut the reply once\n")
        output = read_until(master, lambda o: o.count(DONE) >= 2)
        print("the calls of the model:", len(requests) - before)
        print("the cut off call was not run:", "yes" if CUT_OFF_QUERY_MARKER not in output else "no")
        print("the user is told:", "yes" if "was cut off at the limit of 5000 output tokens" in output else "no")
        print("the cut off reply is not in the conversation:",
              "yes" if not any(m.get("tool_calls") for m in requests[-1]["messages"][-2:]) else "no")

        # A model that keeps reaching the limit is not asked forever.
        before = len(requests)
        os.write(master, b"always cut the reply\n")
        output = read_until(master, lambda o: "so the turn was stopped" in o)
        print("the calls of a model that always reaches the limit:", len(requests) - before)
    finally:
        stop_client(child, master)

    # A skill of the user with the name of a built-in one is used in its place. A lone `?` at
    # the prompt of the agent, which the first `?` switches to, shows the help: it lists the
    # skills with where each of them comes from, and calls no model.
    seen.clear()
    shutil.rmtree(skills)
    write_skill(skills, "web-app", OVERRIDING_SKILL)
    before = len(requests)
    child, master = start_client(server, skills)
    try:
        os.write(master, b"??\n")
        output = read_until(master, lambda o: "tokens used in this session" in o)
        listed = re.search(r"web-app \([^\r\n]*", output)
        print("a skill in place of the built-in one:", listed.group(0).replace(skills, "SKILLS") if listed else "not listed")
        print("the model was not called:", "yes" if len(requests) == before else "no")
    finally:
        stop_client(child, master)
        server.shutdown()
        shutil.rmtree(skills, ignore_errors=True)
main()
PY
