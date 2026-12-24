#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: the DataLakeCatalog database engine requires the USE_AVRO build option.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# A legacy BigLake database keeps `disk`, which a restored definition drops. Restoring into it is accepted only if the
# backup had the same `disk`. Neither the backup nor the restore connects to the catalog.

workdir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${workdir:?}"
mkdir -p "$workdir/metadata" "$workdir/backups"
trap 'rm -rf "${workdir:?}"' EXIT
cat > "$workdir/metadata/with_disk.sql" <<'SQL'
ATTACH DATABASE with_disk
ENGINE = DataLakeCatalog('http://localhost:1/iceberg')
SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', disk = 'default',
    google_adc_client_id = 'id', google_adc_client_secret = 'secret', google_adc_refresh_token = 'token'
SQL
cat > "$workdir/metadata/without_disk.sql" <<'SQL'
ATTACH DATABASE without_disk
ENGINE = DataLakeCatalog('http://localhost:1/iceberg')
SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket',
    google_adc_client_id = 'id', google_adc_client_secret = 'secret', google_adc_refresh_token = 'token'
SQL

$CLICKHOUSE_LOCAL --path "$workdir" --send_logs_level=error -m -q "
    SET allow_database_iceberg = 1;
    BACKUP DATABASE without_disk TO File('$workdir/backups/without_disk') FORMAT Null;
    RESTORE DATABASE without_disk AS with_disk FROM File('$workdir/backups/without_disk')
        SETTINGS create_database = 'must-exist' FORMAT Null; -- { serverError CANNOT_RESTORE_DATABASE }
    BACKUP DATABASE with_disk TO File('$workdir/backups/with_disk') FORMAT Null;
    RESTORE DATABASE with_disk FROM File('$workdir/backups/with_disk') SETTINGS create_database = 'must-exist' FORMAT Null;
    SELECT 'restored into the database with the same disk';
    RESTORE DATABASE with_disk AS without_disk FROM File('$workdir/backups/with_disk')
        SETTINGS create_database = 'must-exist' FORMAT Null;
    SELECT 'restored into the database without disk';" \
    -- --backups.allowed_path="$workdir/backups"

# A catalog type this server does not know does not fail a restore that replaces external engines.
sed -i "s/catalog_type = 'biglake'/catalog_type = 'future_catalog'/" "$workdir/backups/with_disk/metadata/with_disk.sql"
grep -c future_catalog "$workdir/backups/with_disk/metadata/with_disk.sql"
$CLICKHOUSE_LOCAL --path "$workdir" --send_logs_level=error -m -q "
    RESTORE DATABASE with_disk AS skipped FROM File('$workdir/backups/with_disk')
        SETTINGS restore_replace_external_engines_to_null = 1 FORMAT Null;
    SELECT 'restored with the external engine replaced';" \
    -- --backups.allowed_path="$workdir/backups"
