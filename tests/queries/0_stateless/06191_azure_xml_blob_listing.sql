-- Tags: no-fasttest
-- Tag no-fasttest: requires Azurite.

-- Force a multipart upload so the Azure SDK writes an XML block list.
INSERT INTO FUNCTION azureBlobStorage(
    'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06191', concat(currentDatabase(), '/a&b.tsv'), 'TSV', 'auto', 'x UInt64')
SELECT number FROM numbers(1000)
SETTINGS azure_truncate_on_insert = 1, azure_strict_upload_part_size = 1024, azure_max_single_part_upload_size = 1024;

-- A glob reads the XML listing. The fragments around `&amp;` must form a single blob name.
SELECT _file, sum(x)
FROM azureBlobStorage(
    'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06191', concat(currentDatabase(), '/*.tsv'), 'TSV', 'auto', 'x UInt64')
GROUP BY _file;

-- Ten names of about 2400 bytes each in the XML make the listing span several 4 KiB input buffers,
-- so some names are split between buffers and must be joined.
INSERT INTO FUNCTION azureBlobStorage(
    'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06191', concat(currentDatabase(), '/long/', repeat('a&', 400), '{_partition_id}.tsv'), 'TSV', 'auto', 'x UInt64')
PARTITION BY x % 10
SELECT number FROM numbers(100)
SETTINGS azure_truncate_on_insert = 1;

SELECT count(), uniqExact(_file), countIf(_file = concat(repeat('a&', 400), toString(x % 10), '.tsv'))
FROM azureBlobStorage(
    'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;',
    'cont06191', concat(currentDatabase(), '/long/*.tsv'), 'TSV', 'auto', 'x UInt64');
