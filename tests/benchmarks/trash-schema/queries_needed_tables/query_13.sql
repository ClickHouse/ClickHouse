SELECT SearchPhrase, COUNT(*) AS c FROM hits_SearchPhrase WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;
