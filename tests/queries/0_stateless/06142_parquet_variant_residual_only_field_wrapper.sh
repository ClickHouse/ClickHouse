#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Parquet` format is not supported in fasttest.

# A shredded `VARIANT` field wrapper may have only the residual `value` child, without `typed_value`.
# Reading only that field must decode the residual with the dictionary of the enclosing `VARIANT`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"

# The same fixture as in `04141_parquet_variant_value_only_wrapper`: `v.typed_value.b` has `value` but no `typed_value`.
# Rows: {"a":21} and {"a":42,"b":{"x":1},"c":true}.
cat <<'FIXTURE' | base64 --decode | gunzip > "$FILE"
H4sICHRj7mkAA2R1Y2tkYl92YWx1ZV9vbmx5X3ZhcmlhbnQucGFycXVldAB9U91qE0EUPmd2moYm
lgZ7hlnIxVLJsi0a0tRGC4vYEsTLUnrhRaGd/QkW2yo2WRTyGF6LD+SFeN1HEPEJxLMbMbPbVJiZ
PT/fd352zhzuH20T0HMaPiTJQo1qAN5UAIDEZT5bAlCYqJGLkkVHmij+wMgmrVmU2vqMcpfDYb1N
nuVYfVw4WAfY4s32Pg0sgHs2AyCfsMJboANL6zjD3pnlK9KG5Rlpw579B/AbIWMuknBvdkHfSybx
myQ6vY5fp5eGBOwKjRnVTpre/SJFswO6fpmOTWLGJleFXsrMxSTNkY3xx3dpclronCXnGpIlFIlO
GdfZKHAR56pEw7jKhQoXlHTb7tSHNjVdAjfA7F9tJJRUkRr59VA3rDvSy3/vTkGw0N5qcZ92yFn2
Il5X9f2rcCBtxEvM7JrQVPBfcE4QCwml35bTnqkD/zuGWuYToItZ4GotrVxjNWBkVXCsXvmfRKhX
5mOiMY9WNvw/YFxp6YeYtwQLCbda+oXqhf/ZCTUiLyWC4lukVT+lkn5d3TgQ9IY8f8MDL0vfX5+/
vfKy7e6g23uUpFl/70nPC6LJ+UXiJU930mRnNIj3Nt1pG+D2gm88+Yf8iv8AEHmofMoDAAA=
FIXTURE

${CLICKHOUSE_LOCAL} --multiquery --query "
SET allow_experimental_dynamic_type = 1;
SET enable_json_type = 1;
SET input_format_parquet_use_native_reader_v3 = 1;

SELECT 'dynamic', dynamicType(v.b), toString(v.b)
FROM file('${FILE}', Parquet, 'v JSON(b Dynamic)')
ORDER BY toString(v.b)
FORMAT TSVRaw;

SELECT 'path inside', v.\`b.x\`
FROM file('${FILE}', Parquet, 'v JSON(\`b.x\` Nullable(Int64))')
ORDER BY v.\`b.x\`
FORMAT TSVRaw;

SELECT 'path inside of whole value', materialize(v).\`b.x\`
FROM file('${FILE}', Parquet, 'v JSON(\`b.x\` Nullable(Int64))')
ORDER BY materialize(v).\`b.x\`
FORMAT TSVRaw;
"

rm -f "$FILE"
