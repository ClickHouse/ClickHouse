-- A numeric buffer parameter is read in one pass, so its value is limited in length.
SELECT length(asText(bufferCartesian('POINT(0 0)', 1, concat('mitre_limit=0x1p', repeat('0', 1000000), '1')))); -- { serverError BAD_ARGUMENTS }
SELECT length(asText(bufferCartesian('POINT(0 0)', 1, concat('quad_segs=', repeat('0', 1000000), '8')))); -- { serverError BAD_ARGUMENTS }
SELECT length(asText(bufferCartesian('POINT(0 0)', 1, concat('quad_segs=', repeat('0', 990), '8')))) > 0;
SELECT length(asText(bufferCartesian('POINT(0 0)', 1, concat('mitre_limit=', repeat('0', 990), '5 join=mitre')))) > 0;
