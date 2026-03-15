USE tesis;
GO

-- Schemas
SELECT s.name AS schema_name
FROM sys.schemas s
WHERE s.name IN ('dw_load','dw_transform','dw')
ORDER BY s.name;
GO

-- Tablas clave
SELECT
  sch.name AS [schema],
  t.name   AS [table]
FROM sys.tables t
JOIN sys.schemas sch ON sch.schema_id = t.schema_id
WHERE (sch.name = 'dw_load' AND t.name = 'invoice_inbox')
   OR (sch.name = 'dw_transform' AND t.name = 'invoice_document')
   OR (sch.name = 'dw' AND t.name IN ('dim_document_type','dim_party','fact_document'))
ORDER BY sch.name, t.name;
GO

-- Cantidades
SELECT 'dw_load.invoice_inbox' AS tabla, COUNT(*) AS total FROM dw_load.invoice_inbox;
SELECT 'dw_transform.invoice_document' AS tabla, COUNT(*) AS total FROM dw_transform.invoice_document;
SELECT 'dw.fact_document' AS tabla, COUNT(*) AS total FROM dw.fact_document;
GO