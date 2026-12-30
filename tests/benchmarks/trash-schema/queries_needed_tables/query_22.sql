SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits_URL JOIN hits_SearchPhrase USING (id) WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;
