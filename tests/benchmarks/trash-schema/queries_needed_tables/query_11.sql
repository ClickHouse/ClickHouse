SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits_UserID JOIN hits_MobilePhoneModel USING (id) WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10;
