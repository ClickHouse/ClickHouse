SET enable_elasticsearch = 1;

SELECT * FROM elasticsearch('http://localhost:1', 'logs?pretty'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM elasticsearch('http://localhost:1', 'logs#1'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE es_index_with_question_mark ENGINE = Elasticsearch('http://localhost:1', 'logs?pretty'); -- { serverError BAD_ARGUMENTS }
