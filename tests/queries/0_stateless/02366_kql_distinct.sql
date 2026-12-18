DROP TABLE IF EXISTS Customers;
CREATE TABLE Customers
(    
    FirstName Nullable(String),
    LastName String, 
    Occupation String,
    Education String,
    Age Nullable(UInt8)
) ENGINE = Memory;

INSERT INTO Customers VALUES ('Theodore','Diaz','Skilled Manual','Bachelors',28), ('Stephanie','Cox','Management abcd defg','Bachelors',33),('Peter','Nara','Skilled Manual','Graduate Degree',26),('Latoya','Shen','Professional','Graduate Degree',25),('Apple','','Skilled Manual','Bachelors',28),(NULL,'why','Professional','Partial College',38);

set enable_kusto_dialect=1;
set dialect = 'kusto';

print '--  distinct * --';
Customers | distinct * | order by LastName asc;

print '--  distinct one column --';
Customers | distinct Occupation | order by Occupation asc;

print '--  distinct two column --';
Customers | distinct Occupation, Education | order by Occupation asc, Education asc;

print '--  distinct with where --';
-- [removed in the KQL rewrite] Syntax error in KQL query at position 1: 'where' is a pipeline operator, so it must follow a '|', found 'where'
-- Customers where Age <30 | distinct Occupation, Education;

print '--  distinct with where, order --';
Customers | where Age < 30 | order by Age | distinct Occupation, Education | order by Occupation asc, Education asc;
