SELECT UserID, SearchPhrase, COUNT(*) FROM hits_UserID JOIN hits_SearchPhrase USING (id) GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;
