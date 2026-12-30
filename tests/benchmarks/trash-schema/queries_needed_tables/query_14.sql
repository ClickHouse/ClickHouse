SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits_UserID JOIN hits_SearchPhrase USING (id) WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;
