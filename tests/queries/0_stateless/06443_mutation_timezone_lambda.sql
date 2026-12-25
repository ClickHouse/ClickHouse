SET session_timezone = 'Asia/Tokyo';
SET mutations_sync = 2;

DROP TABLE IF EXISTS mutation_lambda SYNC;
CREATE TABLE mutation_lambda (id UInt8, time DateTime, arr Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO mutation_lambda VALUES
    (1, 946684800, ['2000-01-01 01:00:00']),
    (2, 946684800, ['2000-01-02 01:00:00']),
    (3, 946684800, ['other']),
    (4, 946684801, ['other']);

ALTER TABLE mutation_lambda DELETE WHERE arrayExists(time -> time IN tuple('2000-01-01 01:00:00'), arr);
SELECT id FROM mutation_lambda ORDER BY id;

-- The outer parameter is still in scope in a nested lambda.
ALTER TABLE mutation_lambda DELETE WHERE arrayExists(time -> arrayExists(x -> x = 1 AND time = '2000-01-02 01:00:00', [1]), arr);
SELECT id FROM mutation_lambda ORDER BY id;

-- A sibling lambda captures the real column. Midnight UTC is 09:00 in Tokyo.
ALTER TABLE mutation_lambda DELETE WHERE arrayExists((x, time) -> x = 1 AND 'other' = time, [1], arr)
    AND arrayExists(x -> x = 'other' AND time = '2000-01-01 09:00:00', arr);
SELECT id FROM mutation_lambda ORDER BY id;

DROP TABLE mutation_lambda SYNC;
