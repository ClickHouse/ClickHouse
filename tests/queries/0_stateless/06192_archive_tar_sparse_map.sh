#!/usr/bin/env bash
# Tags: no-fasttest
# The fast test build omits `libarchive`.

set -euo pipefail
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

archive="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.tar"
trap 'rm -f "$archive"' EXIT

python3 - "$archive" <<'PY'
import io
import sys
import tarfile

with tarfile.open(sys.argv[1], "w", format=tarfile.PAX_FORMAT) as archive:
    for name, size, extents in [
        ("full", 4, "0,4"),
        ("adjacent", 8, "0,2,2,2"),
        ("disjoint", 8, "0,2,4,2"),
    ]:
        entry = tarfile.TarInfo(name)
        entry.size = 4
        entry.pax_headers = {"GNU.sparse.size": str(size), "GNU.sparse.map": extents}
        archive.addfile(entry, io.BytesIO(b"abcd"))
PY

${CLICKHOUSE_LOCAL} --query "SELECT _file, hex(data) FROM file('$archive :: *', RawBLOB, 'data String') ORDER BY _file"
