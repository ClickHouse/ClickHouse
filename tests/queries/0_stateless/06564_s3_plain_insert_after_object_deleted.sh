#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on S3

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table keeps the key of an object it has committed for a while, so that an insert with
# `s3_create_new_file_on_insert` steps aside from it even if the object storage does not report it yet.
# A plain insert must not take that as proof that the object is still there: once the object is deleted
# through another table, a plain insert writes the key again.

PREFIX="06564_plain_insert_after_object_deleted/${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_writer (x UInt64) ENGINE = S3(s3_conn, filename='${PREFIX}/data.tsv', format=TSV);
    CREATE TABLE t_other (x UInt64) ENGINE = S3(s3_conn, filename='${PREFIX}/data.tsv', format=TSV);

    INSERT INTO t_writer VALUES (1);
    SELECT * FROM t_writer;

    -- The object exists, so a plain insert is refused.
    INSERT INTO t_writer VALUES (2); -- { serverError BAD_ARGUMENTS }

    TRUNCATE TABLE t_other;

    INSERT INTO t_writer VALUES (3);
    SELECT * FROM t_writer;

    DROP TABLE t_writer;
    DROP TABLE t_other;
"
