SET engine_file_truncate_on_insert = 1;
SET param_p = 5;
SET param_label = 'blue';

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {p:UInt8} VALUES (1), (2);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {label:String} VALUES (3);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY ({p:UInt8} + 1) VALUES (4);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY 7 VALUES (5);

SELECT _file, a FROM file(currentDatabase() || '/06321_*.csv', 'CSV', 'a UInt8') ORDER BY a;
