DROP TABLE IF EXISTS inner_view, outer_view_hardcoded_ok;

CREATE VIEW inner_view AS
    SELECT {inner_a:Int32} + {inner_b:Int32} `n`;

CREATE VIEW outer_view_hardcoded_ok AS
    SELECT n * 2 `c`
    FROM inner_view(inner_a=1, inner_b=2);

SELECT * FROM outer_view_hardcoded_ok;

DROP TABLE inner_view, outer_view_hardcoded_ok;
