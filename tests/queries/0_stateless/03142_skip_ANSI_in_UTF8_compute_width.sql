SELECT format('\x1b[38;2;{0};{1};{2}m█\x1b[0m', 255, 128, 128) AS x FORMAT Pretty;
SELECT 'Hello', format('\x1b[38;2;{0};{1};{2}m█\x1b[0m test \x1b[38;2;{0};{1};{2}m█\x1b[0m', 255, 128, 128) AS x FORMAT Pretty;

-- Only a complete SGR sequence takes no visible position: after any other `ESC`, the bytes are text (issue #138612).
SELECT
    visibleWidth('\x1b[38;2;255;128;128m█\x1b[0m'),
    visibleWidth('\x1b[4:3mx\x1b[m'),
    visibleWidth('a\x1b[2Jb'),
    visibleWidth('a\x1b(0b'),
    visibleWidth('a\x1b[31'),
    visibleWidth('a\x1b[>4;2mb'),
    visibleWidth(concat('\x1b[', repeat('1', 300), 'm'))
SETTINGS function_visible_width_behavior = 1;
