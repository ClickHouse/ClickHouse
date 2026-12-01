-- The description of a profile event is sent over the distributed cache protocol,
-- which rejects descriptions longer than 1024 bytes.
SELECT name, length(description) FROM system.events WHERE length(description) > 1024 SETTINGS system_events_show_zero_values = 1;
