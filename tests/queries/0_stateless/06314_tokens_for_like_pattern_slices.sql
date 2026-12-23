-- tokensForLikePattern: tokens longer than 16 bytes, tokens continued after an escaped byte, FixedString input, several rows.
SELECT tokensForLikePattern('abcdefghijklmnopqrstuvwxyz0123456789 ok');
SELECT tokensForLikePattern('ab\\cd ef\\\\gh');
SELECT tokensForLikePattern('abcdefghij\\klmnopqrstuvwxyz %x y\\%');
SELECT tokensForLikePattern(toFixedString('ab\\cd ef%', 16));
SELECT tokensForLikePattern(materialize(concat(toString(number), ' abcdefghijklmnopqrstu\\vwxyz ok%'))) FROM numbers(3);
