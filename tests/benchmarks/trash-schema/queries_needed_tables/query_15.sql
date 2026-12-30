SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits_SearchEngineID JOIN hits_SearchPhrase USING (id) WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10;
