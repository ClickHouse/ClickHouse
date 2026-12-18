#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI agent of the client is not compiled in the fast test build.

# `? login` asks for an API key with a prompt that never shows what is typed: a bullet is echoed for every character of the key, and the keys that edit a line work ("An API key ... The key is not shown" and the key table of docs/concepts/features/connect-to-clickhouse/native-tools/clickhouse-client.mdx).
# This drives that prompt three times on a pseudo-terminal. Enter with nothing typed is an empty key, which the client reports and does not take. Ctrl+D with nothing typed gives the prompt up before the key is looked at, so that report does not come.
# The third time a key is typed with the line edited: Ctrl+U erases everything typed so far, an arrow key is not a part of the key, Ctrl+D with something typed deletes the character under the cursor - there is none - so it is ignored and the prompt reads on, which the Backspace sent behind it proves by erasing a bullet of the secret instead of answering another question, and that Backspace erases a character of two bytes as a whole. The key the client ends up with is therefore exactly the string that none of those keys touched, and that is what the saved file holds.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 - <<'PY'
import codecs, fcntl, itertools, os, pty, re, select, shlex, signal, struct, termios, time
TIMEOUT_SECONDS, TEARDOWN_SECONDS = 60, 30
HINT, ERASE, POINTER, BULLET = "Enter to choose, Esc to cancel", "\x1b[J", "❯ ", "●"
ESCAPES = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
LABEL, PROMPT = "Anthropic: an API key", "Anthropic API key: "
NO_KEY, SAVE, DONE = "No key was entered.", "Save the key for future sessions in", "to choose another one"
# A key that nothing the client writes could hold, so finding it anywhere would mean it was echoed.
TYPED, ERASED, ACCENT = "qzjxw-37", "zzznope", "é"
# What erasing the bullet of the accent writes: the cursor goes to the column that bullet is in, which only a prompt that still holds the eight characters of TYPED behind it can ask for.
CURSOR = "\x1b[%dG\x1b[K" % (len(PROMPT) + len(TYPED) + 1)
UP, DOWN, BACKSPACE, CTRL_C, CTRL_D, CTRL_U = "\x1b[A", "\x1b[B", "\x7f", "\x03", "\x04", "\x15"
HOME = os.path.join(os.environ["CLICKHOUSE_TMP"], os.environ["CLICKHOUSE_TEST_UNIQUE_NAME"] + ".home")
SAVED = os.path.join(HOME, "xdg", "clickhouse", "ai.xml")
os.makedirs(HOME, exist_ok=True)
yn = lambda condition: "yes" if condition else "no"

pid, master = pty.fork()
if pid == 0:
    os.environ["TERM"], os.environ["LC_ALL"] = "xterm", "C.UTF-8"
    fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 400, 0, 0))
    # A credential of this machine would be a provider, and an empty PATH holds none of the tools.
    for variable in ["OPENAI_API_KEY", "OPENAI_BASE_URL", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN",
                     "ANTHROPIC_BASE_URL", "GOOGLE_API_KEY", "GEMINI_API_KEY", "AWS_BEARER_TOKEN_BEDROCK"]:
        os.environ.pop(variable, None)
    os.environ["HOME"], os.environ["PATH"] = HOME, os.path.join(HOME, "bin")
    os.environ["XDG_CONFIG_HOME"] = os.path.join(HOME, "xdg")
    os.environ["OLLAMA_HOST"] = "127.0.0.1:9"  # Nothing listens on the discard port.
    argv = shlex.split(os.environ["CLICKHOUSE_LOCAL"]) + ["--history_file=/dev/null"]
    os.execv(argv[0], argv)

output, gone, decode = "", False, codecs.getincrementaldecoder("utf-8")("replace").decode
# Read until a marker shows up and return what was read since the last call. One that does not come is reported, so that the diff of the failure shows it. A read of a terminal ends wherever it ends, so the decoding is incremental: a character that two reads share stays whole.
def expect(*markers):
    global output, gone
    start, deadline = len(output), time.time() + TIMEOUT_SECONDS
    while not any(marker in output[start:] for marker in markers):
        if gone or time.time() >= deadline:
            print("NOT SEEN: " + " / ".join(markers))
            break
        if not select.select([master], [], [], 0.3)[0]:
            continue
        try:
            chunk = os.read(master, 65536)
        except OSError:
            chunk = b""
        output, gone = output + decode(chunk, not chunk), not chunk
    return output[start:]

# Take the item of the menu drawn last whose line holds the label: the order of the items is what the
# machine has. A menu opens at the item it was left at, so the selection moves from the pointer.
def choose(text, label):
    lines = ESCAPES.sub("", text[text.rfind(ERASE) + len(ERASE):]).splitlines()
    items = [l.rstrip() for l in itertools.takewhile(lambda l: l.strip(), lines) if l.startswith((POINTER, "  "))]
    at = next((index for index, item in enumerate(items) if item.startswith(POINTER)), 0)
    for index, item in enumerate(items):
        if label in item[2:]:
            steps = index - at
            os.write(master, ((DOWN if steps > 0 else UP) * abs(steps) + "\r").encode())
            return
    print("NOT OFFERED: " + label + " in " + repr([item[2:] for item in items]))
    os.write(master, CTRL_C.encode())

def saved_key():
    if not os.path.exists(SAVED):
        return "no file"
    found = re.search(r"<api_key>([^<]*)</api_key>", open(SAVED).read())
    return found.group(1) if found else "no key in the file"

expect(":)")
os.write(master, b"? login\n")
choose(expect(HINT), LABEL)
print("prompt: " + (PROMPT.rstrip() if PROMPT in expect(PROMPT) else "NOT SEEN"))

os.write(master, b"\r")
after_enter = expect(HINT)
print("said no key was entered after Enter: " + yn(NO_KEY in after_enter))
print("menu came back after Enter: " + yn(HINT in after_enter))

choose(after_enter, LABEL)
expect(PROMPT)
os.write(master, CTRL_D.encode())
after_cancel = expect(HINT)
print("said no key was entered after Ctrl+D: " + yn(NO_KEY in after_cancel))
print("menu came back after Ctrl+D: " + yn(HINT in after_cancel))

choose(after_cancel, LABEL)
expect(PROMPT)
os.write(master, (ERASED + ACCENT + CTRL_U + TYPED + ACCENT + UP + CTRL_D + BACKSPACE).encode())
echoed = expect(CURSOR, SAVE)
print("still typing the key after Ctrl+D: " + yn(CURSOR in echoed and SAVE not in echoed))
print("echoed: %d bullets for %d characters typed" % (echoed.split("\n")[0].count(BULLET), len(ERASED + ACCENT + TYPED + ACCENT)))
os.write(master, b"\r")
asked = expect(SAVE, HINT)
print("asked whether to save the key: " + yn(SAVE in asked))
if SAVE in asked:
    os.write(master, b"y\n")
    expect(DONE)
print("saved key: " + saved_key())
print("what was typed is shown: " + yn(TYPED in output))
signal.signal(signal.SIGALRM, lambda *_: os.kill(pid, signal.SIGKILL))
signal.alarm(TEARDOWN_SECONDS)
os.close(master)
os.waitpid(pid, 0)
PY
