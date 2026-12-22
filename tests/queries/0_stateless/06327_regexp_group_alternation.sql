SET optimize_rewrite_regexp_functions = 1;

-- Literal parentheses inside groups must not hide the top-level alternation.
SELECT replaceRegexpAll(materialize('COUNT(x)'), '^(?i)(count[(])|([)])', '');
SELECT replaceRegexpAll(materialize('a( a('), '(?i)(a[(])|(b[)])c$', 'Z');
SELECT replaceRegexpAll(materialize('COUNT(x)'), '^(?i)(count\\Q(\\E)|(\\Q)\\E)', '');
SELECT replaceRegexpAll(materialize('COUNT(x)'), '^(?i)(count[[:digit:](])|([)])', '');
