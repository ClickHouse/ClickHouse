SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits_ResolutionWidth JOIN hits_AdvEngineID USING (id);
