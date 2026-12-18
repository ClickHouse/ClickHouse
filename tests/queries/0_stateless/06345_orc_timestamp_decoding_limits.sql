-- Tags: no-fasttest
-- Tag no-fasttest: the ORC input format is not built in fasttest.

-- A timestamp of an ORC file is stored in two streams (ORCv1, "Timestamp Columns",
-- https://orc.apache.org/specification/ORCv1/): DATA holds the seconds relative to 2015-01-01 00:00:00 in the
-- local time zone of the writer, which the stripe footer names, and SECONDARY holds the nanoseconds, whose
-- lowest three bits count the trailing zeros that the writer removed. The reader adds the base of the writer
-- to the seconds, and then keeps the wall clock of the writer by adding the difference between the offset of
-- the writer from UTC and the offset of the reader (`input_format_orc_reader_time_zone_name`, GMT by default).
-- A file whose nanoseconds are out of range, or whose seconds overflow in one of those two additions, is
-- rejected instead of being decoded into a wrong instant.
--
-- Every argument below is a complete ORC file with one `timestamp` column, written by hand because no writer
-- produces these values: the header "ORC"; one stripe with a DATA and a SECONDARY stream, each one an RLEv1
-- literal run (the column encoding is DIRECT), followed by the stripe footer with the time zone of the writer;
-- the footer with the two types and the number of the rows; the postscript with compression NONE and the magic
-- "ORC"; and the length of the postscript in the last byte.

SET input_format_orc_reader_time_zone_name = 'GMT';
-- Without this, `Saturate` would turn the error of the last two files into the largest DateTime64 value.
SET date_time_overflow_behavior = 'throw';

-- A writer in Europe/London, whose offset is +00:00 in January and +01:00 in July, read in GMT: both values
-- keep the wall clock 12:34:56.123456789 of the writer, the July one through the adjustment of the offsets.
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243fee0f7e7b501c0bddcc401fea8d1f9d603a8d1f9d6030a0608011001180b0a0608051001180b12020800120208001a0d4575726f70652f4c6f6e646f6e080310401a0a080310001816202728022208080c1201011a017422020809300240904e08231000188080102202000c2800300682f403034f524317')) ORDER BY t;

-- The nanoseconds are 1000000000, one more than the largest valid value; the encoded 8000000000 removes no
-- trailing zero.
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243ff00ff80a0d9e61d0a060801100118020a0608051001180612020800120208001a03474d54080310281a0a080310001808201d28012208080c1201011a017422020809300140904e08231000188080102202000c2800300682f403034f524317')); -- { serverError INCORRECT_DATA }

-- A writer in GMT, whose base is 1420070400: the seconds 9223372036854775807 overflow when the base is added,
-- while 9223372036854775807 - 1420070400 is decoded and only then found outside the range of DateTime64(9).
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243fffeffffffffffffffff01ff000a0608011001180b0a0608051001180212020800120208001a03474d540803102d1a0a08031000180d201d28012208080c1201011a017422020809300140904e08231000188080102202000c2800300682f403034f524317')); -- { serverError INCORRECT_DATA }
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243fffec7dbb5f5ffffffff01ff000a0608011001180b0a0608051001180212020800120208001a03474d540803102d1a0a08031000180d201d28012208080c1201011a017422020809300140904e08231000188080102202000c2800300682f403034f524317')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }

-- A writer in Asia/Tokyo, whose base is 1420070400 - 32400: the seconds 9223372035434737807 reach
-- 9223372036854775807 when the base is added, so that the adjustment of +09:00 to GMT overflows; 32401 seconds
-- less leave room for it, and the decoded value is outside the range of DateTime64(9) instead.
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243ff9ec2dfb5f5ffffffff01ff000a0608011001180b0a0608051001180212020800120208001a0a417369612f546f6b796f080310341a0a08031000180d202428012208080c1201011a017422020809300140904e08231000188080102202000c2800300682f403034f524317')); -- { serverError INCORRECT_DATA }
SELECT t FROM format(ORC, 't DateTime64(9, \'UTC\')',
    unhex('4f5243fffcc7dbb5f5ffffffff01ff000a0608011001180b0a0608051001180212020800120208001a0a417369612f546f6b796f080310341a0a08031000180d202428012208080c1201011a017422020809300140904e08231000188080102202000c2800300682f403034f524317')); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
