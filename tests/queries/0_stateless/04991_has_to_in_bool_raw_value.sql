SELECT has([2], materialize(reinterpret(unhex('02'), 'Bool'))) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT has([2], materialize(reinterpret(unhex('02'), 'Bool'))) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT notHas([2], materialize(reinterpret(unhex('02'), 'Bool'))) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT notHas([2], materialize(reinterpret(unhex('02'), 'Bool'))) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT has([true, false], materialize(true)) SETTINGS optimize_rewrite_has_to_in = 1;
