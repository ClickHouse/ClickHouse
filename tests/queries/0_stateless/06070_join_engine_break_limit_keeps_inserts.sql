-- Tags: no-random-detach
-- Tag no-random-detach: the rows of an insert that failed with `throw` are kept only in memory, not in the file that `ATTACH` loads

-- A `Join` table takes every inserted block. A `break` limit that an earlier insert reached does not drop the rows of later
-- inserts, and the table restores all of them from its file. With `throw`, each insert keeps its rows and checks the limit
-- again.

DROP TABLE IF EXISTS join_break;
CREATE TABLE join_break (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k)
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'break', join_any_take_last_row = 1;

INSERT INTO join_break VALUES (1, 10);
INSERT INTO join_break VALUES (1, 20);
INSERT INTO join_break VALUES (2, 30);
SELECT 'inserted', joinGet('join_break', 'v', toUInt64(1)), joinGet('join_break', 'v', toUInt64(2));

DETACH TABLE join_break;
ATTACH TABLE join_break;
SELECT 'restored', joinGet('join_break', 'v', toUInt64(1)), joinGet('join_break', 'v', toUInt64(2));

DROP TABLE join_break;

DROP TABLE IF EXISTS join_throw;
CREATE TABLE join_throw (k UInt64) ENGINE = Join(ANY, LEFT, k)
    SETTINGS max_rows_in_join = 1, join_overflow_mode = 'throw', join_any_take_last_row = 0;

INSERT INTO join_throw VALUES (1), (1), (1), (1), (2); -- { serverError SET_SIZE_LIMIT_EXCEEDED }
INSERT INTO join_throw VALUES (1); -- { serverError SET_SIZE_LIMIT_EXCEEDED }
INSERT INTO join_throw VALUES (3); -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT 'after exceptions', arraySort(groupArray(k)) FROM join_throw;

DROP TABLE join_throw;
