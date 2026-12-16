## How this data is generated?

The table is written by ClickHouse, then changed by hand.

``` sql
CREATE TABLE written (id Int64, name String) ENGINE = IcebergS3(s3_conn, filename = 'iceberg_position_deletes_without_bounds') SETTINGS iceberg_format_version = 2;
INSERT INTO written SELECT number, 'name_' || toString(number) FROM numbers(10) SETTINGS max_insert_threads = 1;
INSERT INTO written SELECT number + 10, 'name_' || toString(number + 10) FROM numbers(10) SETTINGS max_insert_threads = 1;
INSERT INTO written SELECT number + 20, 'name_' || toString(number + 20) FROM numbers(10) SETTINGS max_insert_threads = 1;
ALTER TABLE written DELETE WHERE id = 1;
ALTER TABLE written DELETE WHERE id = 12;
ALTER TABLE written DELETE WHERE id = 23;
```

This gives 3 data files of 10 rows and 3 position delete files, each with one row of one data file. A new snapshot then replaces the others.

- The bounds of `file_path` are removed from the manifests of the position delete files. Every delete file is then attached to every data file, as a delete file that holds rows of several data files is.
- The delete file of `id = 1` is rewritten by `pyarrow` under the name `optional-...-deletes.parquet`, with an optional `file_path` and a required `pos`.
- The metadata keeps only the new snapshot. The files that it does not reach are removed.

A read returns 27 rows and attaches 9 position delete files to the data files, 6 of them without a row to delete.
