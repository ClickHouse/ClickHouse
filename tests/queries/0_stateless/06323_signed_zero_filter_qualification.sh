#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

PYTHONPATH="$CUR_DIR/.." python3 -B - <<'PY'
import csv
import io
import os
from collections import Counter

from qualify_signed_zero import mixed_sign_filters, optimizer_status, qualification_exit

# The engine can keep either zero. Both set operations must have valid controls.
output = io.StringIO()
mixed_sign_filters(os.environ["CLICKHOUSE_BINARY"], os.environ["CLICKHOUSE_TMP"], "default", None, csv.writer(output))
statuses = Counter(row[-1] for row in csv.reader(output.getvalue().splitlines()))
assert sum(statuses.values()) == 2
print("mixed", qualification_exit({"pass": 1}, statuses))

# Check the allowed change, a wrong sign, an extra row and two invalid controls.
positive = (1, 0, 1, 0, 1)
negative = (1, 1, 0, 0, 1)
empty = (0, 0, 0, 0, 0)
duplicates = (2, 2, 0, 0, 2)
for before, control, result in (
    (positive, empty, negative),
    (positive, empty, positive),
    (positive, empty, duplicates),
    (positive, negative, negative),
    (duplicates, negative, negative),
):
    verdict = optimizer_status("INTERSECT DISTINCT", "+-", "-", before, control, result)
    print(verdict, qualification_exit({"pass": 1}, statuses, {verdict: 1}))
PY
