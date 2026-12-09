SET compatibility = '26.11';
SELECT getSetting('experimental_join_fingerprint_mode'), getSetting('join_fingerprint_probe_history_blocks');

SET experimental_join_fingerprint_mode = 0, join_fingerprint_probe_history_blocks = 2;
SET compatibility = '26.10';
SELECT getSetting('experimental_join_fingerprint_mode'), getSetting('join_fingerprint_probe_history_blocks');
