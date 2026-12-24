-- https://github.com/ClickHouse/ClickHouse/issues/140098
-- A dict*/joinGet call without arguments as the name argument of another dict*/joinGet call must not crash the server.

DROP TABLE IF EXISTS src_nameless;
CREATE TABLE src_nameless (k UInt64, v String) ENGINE = Memory;

CREATE DICTIONARY d_nameless (k UInt64, v String DEFAULT '' EXPRESSION dictGet(dictGet(), 'v', k))
    PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src_nameless')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY d_nameless_join (k UInt64, v String DEFAULT '' EXPRESSION dictGet(joinGet(), 'v', k))
    PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src_nameless')) LAYOUT(FLAT()) LIFETIME(0);
SELECT name FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name;
SELECT dictGet('d_nameless', 'v', toUInt64(1)); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

CREATE TABLE t_dist_nameless (k UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), src_nameless, dictGet()); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

DROP DICTIONARY d_nameless;
DROP DICTIONARY d_nameless_join;
DROP TABLE IF EXISTS t_dist_nameless;
DROP TABLE src_nameless;
