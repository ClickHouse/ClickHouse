-- Tags: no-fasttest
-- no-fasttest: needs ICU

-- Collated order of ASCII text: case variants, short and long shared prefixes, contractions, conditional contraction
-- starters, numeric ordering, ignorable bytes, and contractions or non-ASCII bytes right after a shared ASCII prefix.
-- Strings that compare equal under a collation come out reversed with `id DESC`.

DROP TABLE IF EXISTS t_collation_ascii;
CREATE TABLE t_collation_ascii (id UInt32, s String) ENGINE = Memory;
INSERT INTO t_collation_ascii VALUES
    (1, 'abc'), (2, 'Abc'), (3, 'aBc'), (4, 'abC'), (5, 'ABC'), (6, 'abd'), (7, 'ABD'), (8, 'Abd'), (9, 'ab'),
    (10, 'AB'), (11, 'abc'), (12, 'ABc'), (13, 'prefix_shared_ab'), (14, 'prefix_shared_ac'), (15, 'prefix_shared_aB'),
    (16, 'prefix_sHared_ab'), (17, 'prefix_shbred_ab'), (18, 'Prefix_shared_ab'), (19, 'prefix_shared_a'),
    (20, 'prefix_shared_long_ascii_1'), (21, 'prefix_shared_long_ascii_2'), (22, 'prefix_shared_long_ascii_A'),
    (23, 'prefix_shared_long_ascii_a'), (24, 'prefix_shared_long_ascii'), (25, 'Prefix_shared_long_ascii_1'),
    (26, 'prefix_shared_long_ascii_é'), (27, 'prefix_shared_long_ascii_e\xCC\x81'), (28, 'prefix_shared_long_ascii_ж'),
    (29, 'prefix_shared_long_ascii_e\xCC\x80'), (30, 'zzzzzzzzch1'), (31, 'zzzzzzzzch2'), (32, 'zzzzzzzzcz'),
    (33, 'zzzzzzzzh'), (34, 'c'), (35, 'ca'), (36, 'ch'), (37, 'cha'), (38, 'cz'), (39, 'h'), (40, 'hz'), (41, 'Ch'),
    (42, 'CH'), (43, 'i'), (44, 'aa'), (45, 'aab'), (46, 'Aa'), (47, 'AA'), (48, 'ab'), (49, 'z'), (50, 'å'),
    (51, 'ą'), (52, 'a\xCC\xA8'), (53, 'ab'), (54, 'b'), (55, 'å'), (56, 'a\xCC\x8A'), (57, 'az'), (58, 'ö'),
    (59, 'o\xCC\x88'), (60, 'oz'), (61, 'ia'), (62, 'ya'), (63, 'Ia'), (64, 'Ya'), (65, 'iz'), (66, 'yz'), (67, 'i'),
    (68, 'I'), (69, 'ı'), (70, 'İ'), (71, 'ia'), (72, 'Ia'), (73, 'd'), (74, 'dz'), (75, 'dza'), (76, 'dzs'),
    (77, 'e'), (78, 'l·l'), (79, 'll'), (80, 'lm'), (81, 'item2'), (82, 'item10'), (83, 'item02'), (84, 'a1'),
    (85, 'a01'), (86, 'a10'), (87, 'a b'), (88, 'a-b'), (89, 'ab'), (90, 'a_b'), (91, ' ab'), (92, 'a.b'), (93, ''),
    (94, '\0'), (95, 'a\0b'), (96, 'a\x01b'), (97, 'ab\x01'), (98, 'a\tb'), (99, '\x01'), (100, 'é'), (101, 'ж'),
    (102, '中'), (103, '\x80'), (104, '\xFF'), (105, 'a\x80'), (106, 'a\xFF'), (107, '1'), (108, 'a'), (109, 'A'),
    (110, 'https://example.com/дом'), (111, 'https://example.com/дым'), (112, 'https://example.com/abc'),
    (113, 'https://example.com/'), (114, 'xxxxxxxxdzs'), (115, 'xxxxxxxxdzz'), (116, 'xxxxxxxxdz'),
    (117, 'xxxxxxxxl·l'), (118, 'xxxxxxxxll'),
    (119, 'xxxxxxxxaaa'), (120, 'xxxxxxxxaab'), (121, 'xxxxxxxxa\xCC\x8A'), (122, 'xxxxxxxxaz');

SELECT 'en', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en', id);
SELECT 'en DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en', id DESC);
SELECT 'en-u-ks-level1', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level1', id);
SELECT 'en-u-ks-level1 DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level1', id DESC);
SELECT 'en-u-ks-level2', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level2', id);
SELECT 'en-u-ks-level2 DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level2', id DESC);
SELECT 'en-u-kc-true', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kc-true', id);
SELECT 'en-u-kc-true DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kc-true', id DESC);
SELECT 'en-u-ks-level1-kc-true', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level1-kc-true', id);
SELECT 'en-u-ks-level1-kc-true DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-level1-kc-true', id DESC);
SELECT 'en-u-kf-upper', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kf-upper', id);
SELECT 'en-u-kf-upper DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kf-upper', id DESC);
SELECT 'fr-ca', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'fr-ca', id);
SELECT 'fr-ca DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'fr-ca', id DESC);
SELECT 'en-u-kn-true', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kn-true', id);
SELECT 'en-u-kn-true DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-kn-true', id DESC);
SELECT 'en-u-ka-shifted', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ka-shifted', id);
SELECT 'en-u-ka-shifted DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ka-shifted', id DESC);
SELECT 'en-u-ks-identic', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-identic', id);
SELECT 'en-u-ks-identic DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'en-u-ks-identic', id DESC);
SELECT 'cs', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'cs', id);
SELECT 'cs DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'cs', id DESC);
SELECT 'da', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'da', id);
SELECT 'da DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'da', id DESC);
SELECT 'sv', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'sv', id);
SELECT 'sv DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'sv', id DESC);
SELECT 'pl', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'pl', id);
SELECT 'pl DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'pl', id DESC);
SELECT 'lt', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'lt', id);
SELECT 'lt DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'lt', id DESC);
SELECT 'tr', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'tr', id);
SELECT 'tr DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'tr', id DESC);
SELECT 'hu', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'hu', id);
SELECT 'hu DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'hu', id DESC);
SELECT 'ca', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'ca', id);
SELECT 'ca DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'ca', id DESC);
SELECT 'es-u-co-trad', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'es-u-co-trad', id);
SELECT 'es-u-co-trad DESC', groupArray(id) FROM (SELECT id FROM t_collation_ascii ORDER BY s COLLATE 'es-u-co-trad', id DESC);

DROP TABLE t_collation_ascii;
