-- An acyclic chain of `Merge` tables forwarding the inserts is followed however long it is.

CREATE TABLE dst (a UInt64) ENGINE = Memory;
CREATE TABLE m20 (a UInt64) ENGINE = Merge(currentDatabase(), '^dst$', 'dst');
CREATE TABLE m19 (a UInt64) ENGINE = Merge(currentDatabase(), '^m20$', 'm20');
CREATE TABLE m18 (a UInt64) ENGINE = Merge(currentDatabase(), '^m19$', 'm19');
CREATE TABLE m17 (a UInt64) ENGINE = Merge(currentDatabase(), '^m18$', 'm18');
CREATE TABLE m16 (a UInt64) ENGINE = Merge(currentDatabase(), '^m17$', 'm17');
CREATE TABLE m15 (a UInt64) ENGINE = Merge(currentDatabase(), '^m16$', 'm16');
CREATE TABLE m14 (a UInt64) ENGINE = Merge(currentDatabase(), '^m15$', 'm15');
CREATE TABLE m13 (a UInt64) ENGINE = Merge(currentDatabase(), '^m14$', 'm14');
CREATE TABLE m12 (a UInt64) ENGINE = Merge(currentDatabase(), '^m13$', 'm13');
CREATE TABLE m11 (a UInt64) ENGINE = Merge(currentDatabase(), '^m12$', 'm12');
CREATE TABLE m10 (a UInt64) ENGINE = Merge(currentDatabase(), '^m11$', 'm11');
CREATE TABLE m9 (a UInt64) ENGINE = Merge(currentDatabase(), '^m10$', 'm10');
CREATE TABLE m8 (a UInt64) ENGINE = Merge(currentDatabase(), '^m9$', 'm9');
CREATE TABLE m7 (a UInt64) ENGINE = Merge(currentDatabase(), '^m8$', 'm8');
CREATE TABLE m6 (a UInt64) ENGINE = Merge(currentDatabase(), '^m7$', 'm7');
CREATE TABLE m5 (a UInt64) ENGINE = Merge(currentDatabase(), '^m6$', 'm6');
CREATE TABLE m4 (a UInt64) ENGINE = Merge(currentDatabase(), '^m5$', 'm5');
CREATE TABLE m3 (a UInt64) ENGINE = Merge(currentDatabase(), '^m4$', 'm4');
CREATE TABLE m2 (a UInt64) ENGINE = Merge(currentDatabase(), '^m3$', 'm3');
CREATE TABLE m1 (a UInt64) ENGINE = Merge(currentDatabase(), '^m2$', 'm2');
CREATE TABLE m0 (a UInt64) ENGINE = Merge(currentDatabase(), '^m1$', 'm1');

INSERT INTO m0 SETTINGS async_insert = 0 VALUES (1);
INSERT INTO m0 SETTINGS async_insert = 0, max_insert_threads = 4 SELECT number FROM numbers(10);
SELECT count(), sum(a) FROM dst;
