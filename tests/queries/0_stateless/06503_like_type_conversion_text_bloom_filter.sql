-- A text bloom filter index over an `IPv6` column holds the raw bytes of the addresses, while `LIKE`
-- with `allow_implicit_string_conversion_in_like` matches their textual representation:
-- the index must not be used to skip granules by the pattern.

SET allow_implicit_string_conversion_in_like = 1;

DROP TABLE IF EXISTS t_like_ipv6;
CREATE TABLE t_like_ipv6
(
    ip IPv6,
    INDEX ip_ngram ip TYPE ngrambf_v1(3, 1024, 3, 0) GRANULARITY 1,
    INDEX ip_token ip TYPE tokenbf_v1(1024, 3, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_like_ipv6 VALUES ('2001:db8::1'), ('::1'), ('fe80::1');

SELECT count() FROM t_like_ipv6 WHERE ip LIKE '2001:%' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_like_ipv6 WHERE ip LIKE '2001:%' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_like_ipv6 WHERE ip LIKE '%db8%' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_like_ipv6 WHERE ip NOT LIKE '2001:db8::1' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_like_ipv6 WHERE ip NOT LIKE '2001:db8::1' SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_like_ipv6 WHERE like(ip, '2001:%', '\\') SETTINGS use_skip_indexes = 1;

-- The indexes are not used for such a condition.
SELECT trim(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM t_like_ipv6 WHERE ip LIKE '2001:%')
WHERE explain LIKE '%Name:%';

DROP TABLE t_like_ipv6;
