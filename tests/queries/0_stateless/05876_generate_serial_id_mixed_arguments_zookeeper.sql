-- Tags: zookeeper

SELECT generateSerialID(materialize(currentDatabase() || '_serial_id_mixed_arguments'));
SELECT generateSerialID(currentDatabase() || '_serial_id_mixed_arguments');
