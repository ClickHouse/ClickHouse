INSERT INTO agent_trace_spans VALUES
('a','good','root','',1),('a','good','tool','root',2),('a','good','eval','tool',3),
('a','missing','root','',1),('a','missing','tool','absent',2),
('a','cycle','root','',1),('a','cycle','x','y',2),('a','cycle','y','x',3),
('a','dup','root','',1),('a','dup','root','',1),
('a','multi','root','',1),('a','multi','root2','',2),
('a','cross','root','',1),('a','cross','tool','foreign',2),
('b','cross','foreign','',1);
SELECT throwIf(count() != 7, 'wrong number of traces') FROM agent_trace_integrity;
SELECT throwIf(countIf(valid) != 2, 'invalid traces admitted') FROM agent_trace_integrity;
SELECT throwIf(countIf(tenant='a' AND trace_id='good' AND valid) != 1, 'valid trace rejected') FROM agent_trace_integrity;
SELECT throwIf(countIf(trace_id='dup' AND duplicate_ids=1) != 1, 'duplicate not detected') FROM agent_trace_integrity;
SELECT throwIf(countIf(tenant='a' AND trace_id IN ('missing','cycle','cross') AND invalid_edges>0)=0 OR countIf(tenant='a' AND trace_id IN ('missing','cycle','cross') AND invalid_edges>0)!=3, 'bad parent not detected') FROM agent_trace_integrity;
