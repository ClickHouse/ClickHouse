-- Tags: no-replicated-database
-- no-replicated-database: DETACH TABLE without PERMANENTLY.

-- An `http_method` expression of the `url` and `urlCluster` table functions is evaluated once, when
-- `CREATE TABLE ... AS url(...)` creates the table: the stored definition keeps the evaluated method,
-- so a reload under other settings neither fails nor reads with another method.

DROP TABLE IF EXISTS url_method_expr_as;
DROP TABLE IF EXISTS url_cluster_method_expr_as;

SET custom_http_method = 'POST';
CREATE TABLE url_method_expr_as AS url('http://localhost:1/data.csv', CSV, 'x UInt8', http_method = getSetting('custom_http_method'));
CREATE TABLE url_cluster_method_expr_as
    AS urlCluster('test_shard_localhost', 'http://localhost:1/data.csv', CSV, 'x UInt8', http_method = getSetting('custom_http_method'));

SET custom_http_method = '';
DETACH TABLE url_method_expr_as;
ATTACH TABLE url_method_expr_as;
SHOW CREATE TABLE url_method_expr_as FORMAT TSVRaw;
DETACH TABLE url_cluster_method_expr_as;
ATTACH TABLE url_cluster_method_expr_as;
SHOW CREATE TABLE url_cluster_method_expr_as FORMAT TSVRaw;

DROP TABLE url_method_expr_as;
DROP TABLE url_cluster_method_expr_as;
