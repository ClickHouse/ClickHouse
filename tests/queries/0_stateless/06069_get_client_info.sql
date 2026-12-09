-- The test client connects through the native protocol.
SELECT getClientInfo('interface');
SELECT getClientInfo('http_method');
SELECT getClientInfo('http_user_agent');
SELECT getClientInfo('is_initial_query');
SELECT getClientInfo('distributed_depth');
SELECT getClientInfo('query_id') = queryID();
SELECT getClientInfo('initial_query_id') = initialQueryID();
SELECT getClientInfo('user') = currentUser();
SELECT toTypeName(getClientInfo('client_revision'));

-- A default expression records the client of the insert.
DROP TABLE IF EXISTS t_get_client_info;
CREATE TABLE t_get_client_info (x UInt8, interface String DEFAULT getClientInfo('interface')) ENGINE = Memory;
INSERT INTO t_get_client_info (x) SETTINGS async_insert = 0 VALUES (1);
SELECT * FROM t_get_client_info;
DROP TABLE t_get_client_info;

SELECT getClientInfo('no_such_field'); -- { serverError BAD_ARGUMENTS }
SELECT getClientInfo('http_headers'); -- { serverError BAD_ARGUMENTS }
SELECT getClientInfo(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT getClientInfo(materialize('user')); -- { serverError ILLEGAL_COLUMN }
SELECT getClientInfo(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
