SELECT groupConcat(',')(arrayJoin(['', '', 'a']));
SELECT groupConcat(',')(arrayJoin(['', 'a', '']));
SELECT groupConcat(',')(arrayJoin(['', '', '']));
SELECT groupConcat('|', 2)(arrayJoin(['', '', 'ignored']));
SELECT groupConcat('|')(arrayJoin([NULL, '', NULL, 'a']));

-- A zero-row state contributes nothing. An empty string contributes one value.
DROP TABLE IF EXISTS gc_states;
CREATE TABLE gc_states (id UInt8, s AggregateFunction(groupConcat(','), String)) ENGINE = Log;
INSERT INTO gc_states SELECT 0, groupConcatState(',')(toString(number)) FROM numbers(0);
INSERT INTO gc_states SELECT number + 1, groupConcatState(',')(if(number = 1, 'a', '')) FROM numbers(3) GROUP BY number;
DETACH TABLE gc_states;
ATTACH TABLE gc_states;
SELECT id, hex(s) FROM gc_states ORDER BY id;
SELECT length(groupConcatMerge(',')(s)) FROM gc_states WHERE id IN (0, 2);
SELECT length(groupConcatMerge(',')(s)) FROM gc_states WHERE id IN (1, 2);
SELECT groupConcatMerge(',')(s) FROM gc_states WHERE id IN (1, 3);

-- Legacy bytes must survive a read and a write into a new column.
INSERT INTO gc_states SELECT 4, unhex('0162')::AggregateFunction(0, groupConcat(','), String);
INSERT INTO gc_states SELECT 5, unhex('00')::AggregateFunction(0, groupConcat(','), String);
SELECT id, hex(s) FROM gc_states WHERE id >= 4 ORDER BY id;
SELECT length(groupConcatMerge(',')(s)) FROM gc_states WHERE id IN (1, 4, 5);
DROP TABLE gc_states;

-- The limited format already records the row count, even for a zero-length payload.
SELECT groupConcatMerge(',', 2)(unhex('00010000')::AggregateFunction(groupConcat(',', 2), String))
FROM numbers(2);
