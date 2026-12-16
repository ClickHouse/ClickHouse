# An Iceberg table with the object storage layout and data files outside the table location

Written by Spark 4.1.2 with Apache Iceberg 1.11.0 (`iceberg-spark-runtime-4.1_2.13-1.11.0.jar`), Hadoop catalog:

```bash
spark-sql \
  --jars iceberg-spark-runtime-4.1_2.13-1.11.0.jar \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.local.type=hadoop \
  --conf spark.sql.catalog.local.warehouse=file:///tmp/ch_iceberg_object_storage \
  -e "CREATE TABLE local.db.t (id BIGINT, part STRING) USING iceberg PARTITIONED BY (part)
      TBLPROPERTIES ('format-version'='2', 'write.object-storage.enabled'='true',
                     'write.data.path'='file:///tmp/ch_iceberg_object_storage/objects');
      INSERT INTO local.db.t VALUES (1, 'A'), (2, 'A'), (3, 'B');"
```

The table location is `file:///tmp/ch_iceberg_object_storage/db/t`. Iceberg's `ObjectStoreLocationProvider` writes the
data files under `write.data.path` (Iceberg 1.11 rejects the deprecated `write.object-storage.path`), which is outside
the table location, so it adds the last two directories of the location after the hash directories:
`file:/tmp/ch_iceberg_object_storage/objects/<hash>/db/t/part=A/<file>.parquet`.
The `.crc` files of the Hadoop file system are removed.

Used by test `05568_iceberg_paths_spelled_differently`, which queries the table as `db/t` from this directory.
