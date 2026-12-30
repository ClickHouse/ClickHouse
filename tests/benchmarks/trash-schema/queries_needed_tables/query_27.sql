SELECT SearchPhrase FROM hits_EventTime JOIN hits_SearchPhrase USING (id) WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10;
