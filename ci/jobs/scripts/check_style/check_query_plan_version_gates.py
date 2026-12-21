#!/usr/bin/env python3
"""Check the gates of the query plan serialization version (see the rules above
`DBMS_QUERY_PLAN_SERIALIZATION_VERSION` in `src/Core/ProtocolDefines.h`).

- A gate (`..._QUERY_PLAN_SERIALIZATION_VERSION_WITH_<name>`) is a number, which a released version already has, or
  `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`, for a change of the next release. A number above
  `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` is refused: a PR that is open during the cut of a release
  would give it the version of that release, which does not have the change.
- `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` is `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION` if a gate uses it, and
  `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION` if no gate uses it. So a release without changes keeps the
  version of the previous release.
- Only the definitions of gates use `DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`. Code compares with a named gate.
- The `since_plan_version` of a step version (`QueryPlanStepRegistry::StepVersions`) is a gate or a number that is
  not above `DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION`.

Run from the repository root.
"""

import re
import subprocess
import sys

PROTOCOL_DEFINES = "src/Core/ProtocolDefines.h"
LAST = "DBMS_LAST_RELEASED_QUERY_PLAN_SERIALIZATION_VERSION"
NEXT = "DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION"
CURRENT = "DBMS_QUERY_PLAN_SERIALIZATION_VERSION"

GATE = re.compile(
    r"constexpr\s+(?:auto|UInt64|size_t|unsigned)\s+(?P<name>\w*QUERY_PLAN_SERIALIZATION_VERSION_WITH_\w+)\s*=\s*(?P<value>[^;]+);"
)
# `{version, since_plan_version}` in a registration of a step.
STEP_VERSION = re.compile(r"\{\s*\d+\s*,\s*(?P<since>\d+)\s*\}")


def without_comments(text):
    text = re.sub(r"/\*.*?\*/", lambda m: "\n" * m.group(0).count("\n"), text, flags=re.DOTALL)
    return re.sub(r"//.*", "", text)


def definition(text, name):
    m = re.search(rf"^static constexpr auto {name} = ([^;]+);", text, re.MULTILINE)
    if not m:
        raise RuntimeError(f"`{name}` is not defined in {PROTOCOL_DEFINES}")
    return m.group(1).strip()


def source_files():
    out = subprocess.run(
        ["git", "ls-files", "src/*.h", "src/*.cpp"], check=True, capture_output=True, text=True
    ).stdout.split()
    return [f for f in out if "/tests/" not in f]


def line_of(text, pos):
    return text.count("\n", 0, pos) + 1


def main():
    errors = []
    with open(PROTOCOL_DEFINES) as f:
        defines = without_comments(f.read())

    last_value = definition(defines, LAST)
    if not last_value.isdigit():
        errors.append(f"{PROTOCOL_DEFINES}: `{LAST}` must be a number, not `{last_value}`.")
        last = None
    else:
        last = int(last_value)
    if definition(defines, NEXT) != f"{LAST} + 1":
        errors.append(f"{PROTOCOL_DEFINES}: `{NEXT}` must be `{LAST} + 1`.")
    current = definition(defines, CURRENT)
    if current not in (LAST, NEXT):
        errors.append(f"{PROTOCOL_DEFINES}: `{CURRENT}` must be `{LAST}` or `{NEXT}`, not `{current}`.")

    next_gates = []
    for path in source_files():
        with open(path, errors="replace") as f:
            text = without_comments(f.read())
        if "QUERY_PLAN_SERIALIZATION_VERSION" not in text and "StepVersions" not in text:
            continue

        gate_spans = []
        for m in GATE.finditer(text):
            gate_spans.append(m.span())
            name, value = m.group("name"), m.group("value").strip()
            where = f"{path}:{line_of(text, m.start())}"
            if value == NEXT:
                next_gates.append(f"`{name}` ({where})")
            elif value.isdigit():
                if last is not None and int(value) > last:
                    errors.append(
                        f"{where}: the gate `{name}` is {value}, above `{LAST}` ({last}). "
                        f"A gate of a new change is `{NEXT}`."
                    )
            else:
                errors.append(f"{where}: the gate `{name}` must be a number or `{NEXT}`, not `{value}`.")

        if path == PROTOCOL_DEFINES:
            # The definitions of the versions themselves, up to the end of the `static_assert` after them.
            start = text.find(f"static constexpr auto {NEXT} =")
            assert_start = text.find("static_assert(", start)
            if start != -1 and assert_start != -1:
                gate_spans.append((start, text.find(";", assert_start) + 1))

        for m in re.finditer(rf"\b{NEXT}\b", text):
            if any(start <= m.start() < end for start, end in gate_spans):
                continue
            errors.append(
                f"{path}:{line_of(text, m.start())}: `{NEXT}` is used outside the definition of a gate. "
                "Compare with a named gate."
            )

        if last is not None:
            for reg in re.finditer(r"StepVersions\s*\w*\s*\{|registerStep\s*\(", text):
                # The registration ends at the first `;`.
                end = text.find(";", reg.end())
                for m in STEP_VERSION.finditer(text, reg.end(), end if end != -1 else len(text)):
                    since = int(m.group("since"))
                    if since > last:
                        errors.append(
                            f"{path}:{line_of(text, m.start())}: a step version has `since_plan_version` {since}, "
                            f"above `{LAST}` ({last}). Use a gate equal to `{NEXT}`."
                        )

    if next_gates and current != NEXT:
        errors.append(
            f"{PROTOCOL_DEFINES}: `{CURRENT}` must be `{NEXT}`, because these gates use it: " + ", ".join(next_gates)
        )
    if not next_gates and current == NEXT:
        errors.append(
            f"{PROTOCOL_DEFINES}: `{CURRENT}` must be `{LAST}`, because no gate uses `{NEXT}`. "
            "A release without changes keeps the version of the previous release."
        )

    for e in sorted(set(errors)):
        print(e)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
