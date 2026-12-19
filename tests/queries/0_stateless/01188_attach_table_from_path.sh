#!/usr/bin/env bash
# Tags: no-replicated-database, memory-engine

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "attach table test from '/etc/passwd' (s String) engine=File(TSVRaw); -- { serverError SUPPORT_IS_DISABLED }"

# clickhouse-local attaches a table from a path; a relative path is resolved against its working directory.
work_dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"
cd "${work_dir}" || exit 1

$CLICKHOUSE_LOCAL --path "${work_dir}/db" --queries-file /dev/stdin <<'EOF'
CREATE DATABASE d ENGINE = Atomic;
USE d;

attach table test from 'some/path' (n UInt8) engine=Memory; -- { serverError NOT_IMPLEMENTED }
attach table test from 42 (s String) engine=File(TSVRaw); -- { clientError SYNTAX_ERROR }

insert into table function file('01188_attach/file/data.TSV', 'TSV', 's String, n UInt8') values ('file', 42);
attach table file from '01188_attach/file' (s String, n UInt8) engine=File(TSV);
select * from file;
detach table file;
attach table file;
select * from file;

attach table mt from '01188_attach/file' (n UInt8, s String) engine=MergeTree order by n;
select * from mt;
insert into mt values (42, 'mt');
select * from mt;
detach table mt;
attach table mt;
select * from mt;

drop table file;
drop table mt;
EOF

rm -rf "${work_dir}"
