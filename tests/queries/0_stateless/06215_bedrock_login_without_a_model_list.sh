#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the AI agent of the client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `? login` sets an AI provider up (src/Client/AI/AIProviderSetup.h:53-74). This is Amazon Bedrock
# where the credentials list no models: the Region and the ID of the model are typed, not chosen.
python3 - "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}" <<'PY'
import fcntl, os, pty, re, select, shlex, struct, sys, termios, time

WORK = sys.argv[1]
ESCAPES = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]|\x1b[=>]|\r")  # What a terminal draws with.
MENU, END, ENTER, END_OF_INPUT = "Esc to cancel", "\x1b[F", "\r", "\x04"
# Of AWS: a credential, so that Amazon Bedrock is offered and reached for at all, and the HTTP port
# of this test's server, which answers a Bedrock request with an error of its own, as its endpoint:
# the list of the models fails at once, nothing leaves the machine, and the port is not a fixed one.
ENDPOINT = "http://127.0.0.1:" + os.environ["CLICKHOUSE_PORT_HTTP"]
CREDENTIALS = {"AWS_ACCESS_KEY_ID": "test-access-key", "AWS_SECRET_ACCESS_KEY": "test-secret-key",
               "AWS_ENDPOINT_URL": ENDPOINT, "AWS_EC2_METADATA_DISABLED": "true"}

class Client:
    """One `clickhouse local` on a pseudo-terminal, with an environment of its own."""

    def __init__(self, name, environment):
        print(f"{name}:")
        os.makedirs(home := os.path.join(WORK, name), exist_ok=True)
        argv = shlex.split(os.environ["CLICKHOUSE_LOCAL"]) + ["--history_file=/dev/null"]
        # All of the machine's environment but what would take the questions out of its hands.
        kept = {k: v for k, v in os.environ.items()
                if not k.startswith("AWS_") and not k.endswith(("_API_KEY", "_AUTH_TOKEN", "_BASE_URL"))}
        environment = {**kept, "TERM": "xterm", "LC_ALL": "C.UTF-8", "HOME": home,
                       "PATH": home + "/bin", "OLLAMA_HOST": "127.0.0.1:9", **CREDENTIALS, **environment}
        self.text, self.seen, self.gone = "", 0, False
        self.pid, self.terminal = pty.fork()
        if self.pid == 0:
            fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 400, 0, 0))
            os.execve(argv[0], argv, environment)

    def wait(self, marker, limit=60.0):
        """Read until the marker shows up, and return what came since the marker before it."""
        deadline = time.monotonic() + limit
        while marker not in ESCAPES.sub("", self.text[self.seen:]):
            if self.gone or time.monotonic() > deadline:
                return f"NOT SEEN: {marker}"
            if not select.select([self.terminal], [], [], limit)[0]: continue
            try:
                read = os.read(self.terminal, 65536)
            except OSError:  # Nothing holds the other end of the pseudo-terminal anymore.
                read = b""
            self.gone = not read
            self.text += read.decode(errors="replace")
        read = ESCAPES.sub("", self.text[self.seen:])
        self.seen = len(self.text)
        return read

    def press(self, keys):
        if not self.gone:
            os.write(self.terminal, keys.encode())

    def bedrock(self):
        """Type `? login`, choose Amazon Bedrock and return what it asks about the Region: a menu
        discards what is typed before it is drawn, and End takes its last item, Amazon Bedrock."""
        self.press("? login\n")
        self.wait(MENU)
        self.press(END + ENTER)
        return self.wait("AWS Region")

    def model(self, typed):
        self.press(typed + "\n")
        self.wait("[Y/n]")  # The question about keeping the provider for the next sessions,
        self.press("n\n")  # which is answered with `n`: this test saves nothing.
        return self.wait("Type `? model`")

    def leave(self):
        """Ctrl+D until the client is gone, and print how it ended."""
        while not self.gone:
            self.press(END_OF_INPUT * 2)
            self.wait("THE CLIENT IS GONE", limit=0.3)
        print(f"  exit status: {os.waitpid(self.pid, 0)[1]}")

def show(label, beginning, text, whole=False):
    """Print `beginning` when a line of the text has it, with the rest of that line when the whole
    line is asked for: what follows may be an error of the network or the default model of a build."""
    for line in text.replace(ENDPOINT, "<endpoint>").splitlines():
        if beginning in line:
            print(f"  {label}: {line[line.index(beginning):] if whole else beginning}".rstrip())
            return
    print(f"  {label}: NOT SEEN")

# No Region in the environment: the question has no default, and nothing typed is no answer.
first = Client("without_a_region", {})
show("region question", "AWS Region, such as us-east-1:", first.bedrock())
first.press("\n")
show("no region", "No Region was entered.", first.wait(MENU), whole=True)

# A Region, and an endpoint that lists no models: the ID of a model is asked for, not chosen.
first.press(ENTER)
first.wait("AWS Region")
first.press("us-east-1\n")
asked = first.wait("nothing to go back")
show("no model list", "Amazon Bedrock did not list its models in us-east-1:", asked)
show("model question", "The ID of a model or of an inference profile, such as", asked)
set_up = first.model("my.test-model-v1:0")
show("uses", "The AI agent uses", set_up, whole=True)
show("kept", "It is not saved", set_up, whole=True)
first.leave()

# The Region of the environment is offered as the default, and nothing typed takes it.
second = Client("with_a_region", {"AWS_REGION": "us-east-1"})
show("default region question", "AWS Region [us-east-1]:", second.bedrock(), whole=True)
second.press("\n")
second.wait("nothing to go back")
show("uses", "The AI agent uses", second.model("my.test-model-v1:0"), whole=True)
second.leave()
PY
rm -rf "${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
