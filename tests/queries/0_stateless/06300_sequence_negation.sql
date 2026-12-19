SELECT s,
    sequenceMatch('(?1)(!?2)(?3)')(n, e = 'A', e = 'X', e = 'C', e = 'B'),
    sequenceCount('(?1)(!?2)(?3)')(n, e = 'A', e = 'X', e = 'C', e = 'B'),
    sequenceMatch('(?1)(!?2)')(n, e = 'A', e = 'X', e = 'C', e = 'B'),
    sequenceCount('(?1)(!?2)')(n, e = 'A', e = 'X', e = 'C', e = 'B')
FROM
(
    SELECT s, toUInt32(i) AS n, substring(s, i, 1) AS e
    FROM (SELECT arrayJoin(['A', 'ABC', 'ABXC', 'ACAC', 'ACX', 'AXAC', 'XC']) AS s)
    ARRAY JOIN range(1, length(s) + 1) AS i
)
GROUP BY s ORDER BY s;

SELECT sequenceMatchEvents('(?1)(!?2)(?3)')(number, number IN (0, 2), number = 1, number = 3) FROM numbers(4);
SELECT sequenceMatch('(?1)(?t<=2)(?3)(!?2)')(number, number = 0, number = 3, number = 2) FROM numbers(3);
SELECT sequenceMatch('(?1)(!?2)(?3)')(number, number = 0, number = 1, number = 1) FROM numbers(2);

-- Repeated starts must not rescan the same gap for each candidate.
SELECT
    sequenceMatch('(?1)(!?2)(?3)')(number, number < 3000, number = 3000, number = 3001),
    sequenceCount('(?1)(!?2)(?3)')(number, number < 3000, number = 3000, number = 3001),
    sequenceMatchEvents('(?1)(!?2)(?3)')(number, number < 3000, number = 3000, number = 3001)
FROM numbers(3002);
