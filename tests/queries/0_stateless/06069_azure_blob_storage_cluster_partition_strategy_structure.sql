-- Tags: no-fasttest, no-async-insert
-- Tag no-fasttest: needs Azurite

INSERT INTO TABLE FUNCTION azureBlobStorage('DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;', 'cont', concat(currentDatabase(), '_data.csv'), 'CSV', 'auto', 'a UInt32') SETTINGS azure_truncate_on_insert = 1 VALUES (42);

SELECT a FROM azureBlobStorageCluster('test_cluster_one_shard_three_replicas_localhost', 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;', 'cont', concat(currentDatabase(), '_data.csv'), 'CSV', 'auto', 'none', 'a UInt32');
SELECT c1 FROM azureBlobStorageCluster('test_cluster_one_shard_three_replicas_localhost', 'DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;', 'cont', concat(currentDatabase(), '_data.csv'), 'CSV', 'auto', 'none', 'auto');
