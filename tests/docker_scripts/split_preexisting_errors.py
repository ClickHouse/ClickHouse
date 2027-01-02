"""Move the error lines of the upgraded server that the previous release logs too.

Usage: split_preexisting_errors.py <previous release log> <errors> <preexisting>

The upgrade check restarts the previous release right before the upgrade, on the state that the upgraded server
loads, and <previous release log> is the log of that restart. A line of <errors> whose error the previous release
logs there too is not caused by the upgrade: it is moved to <preexisting>, and the other lines stay in <errors>.

An error is the text after `<Error> `, without the stack trace header that ends it and without the text that depends
on the build of the server: its version, also the one inside a quoted inner exception, and the length of an error
response of a ClickHouse server over HTTP, which counts the stack trace in the response. The error of a MergeTree
background task keeps the task id (`<table>::<part>`) with it, so that the same error of another table or part is
another error. The two servers load the same objects, so nothing else is normalized.
"""

import os
import re
import sys

ERROR = "<Error> "
STACK_TRACE_SUFFIX = (
    ", Stack trace (when copying this message, always include the lines below):"
)
VERSION = re.compile(r" \(version [0-9]+(?:\.[0-9]+){3,}(?: \(official build\))?\)")
BODY_LENGTH = re.compile(r", body length: [0-9]+ bytes(?=, body: 'Code: )")
CONTEXT = re.compile(r"\{([^{}]*)\} <Error> ")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def key(line):
    position = line.find(ERROR)
    if position < 0:
        return None
    end = position + len(ERROR)

    message = line[end:]
    if message.endswith("\n"):
        message = message[:-1]
    if message.endswith(STACK_TRACE_SUFFIX):
        message = message[: -len(STACK_TRACE_SUFFIX)]
    message = VERSION.sub("", message)
    message = BODY_LENGTH.sub("", message)

    # A query id, or a background schedule pool id `<pool>::<UUID>`, is different on every server.
    context = CONTEXT.search(line, 0, end)
    task = context.group(1) if context else ""
    if "::" not in task or UUID.fullmatch(task.rsplit("::", 1)[1]):
        task = ""

    return task, message


def open_log(path, mode):
    # Lines end only at `\n`, as for `grep`, and the bytes that are not UTF-8 are written back unchanged.
    return open(path, mode, encoding="utf-8", errors="surrogateescape", newline="\n")


def main():
    previous_log, errors, preexisting = sys.argv[1:]

    with open_log(previous_log, "r") as log:
        previous_keys = {key(line) for line in log}
    previous_keys.discard(None)

    with open_log(errors, "r") as log:
        lines = log.readlines()

    moved = [line for line in lines if key(line) in previous_keys]
    kept = [line for line in lines if key(line) not in previous_keys]

    for path, content in ((preexisting, moved), (errors, kept)):
        with open_log(path + ".tmp", "w") as output:
            output.writelines(content)
    os.replace(preexisting + ".tmp", preexisting)
    os.replace(errors + ".tmp", errors)


if __name__ == "__main__":
    main()
