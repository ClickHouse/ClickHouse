SELECT randomPrintableASCII(toDecimal32(1, 0), number) FROM numbers(0);
SELECT count(), sum(length(s)), countIf(NOT match(s, '^[ -~]*$')) FROM (SELECT randomPrintableASCII(13) AS s FROM numbers(1000));
SELECT sum(length(randomPrintableASCII(number % 20))) FROM numbers(1000);
SELECT length(randomPrintableASCII(0)), length(randomPrintableASCII(materialize(5)));
