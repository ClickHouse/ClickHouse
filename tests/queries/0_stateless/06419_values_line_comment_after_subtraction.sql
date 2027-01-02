-- The first row builds a template with subtraction and a negative literal.
SELECT x FROM format(Values, 'x Int128', '(10 - -1), (20--2\n)') ORDER BY x;
SELECT x FROM format(Values, 'x Int128', '(10 - -1), (20 - -2), (30--3\n)') ORDER BY x;
SELECT x FROM format(Values, 'x Int128', '(10 - -1), (20--2\n)') ORDER BY x SETTINGS input_format_values_deduce_templates_of_expressions = 0;
