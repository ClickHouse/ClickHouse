-- Tags: no-fasttest

SELECT * FROM s3(
        'http://localhost:11111/test/03036_json_archive.zip :: example11.jsonl',
        JSONEachRow,
        'id UInt32, data String'
    )
ORDER BY tuple(*)
SETTINGS s3_ignore_file_doesnt_exist=1, use_cache_for_count_from_files=0;

SELECT * FROM s3Cluster('test_shard_localhost', 'http://localhost:11111/test/{03275_missing,a,b}.tsv', 'TSV', 'c1 UInt64, c2 UInt64, c3 UInt64')
ORDER BY tuple(*)
SETTINGS s3_ignore_file_doesnt_exist = 1, max_threads = 1;
