USE tesis;
GO

-- Pegá acá tu uid cuando debugeás
DECLARE @uid NVARCHAR(50) = 'PEGAR_UID_ACA';

-- LOAD
SELECT * FROM dw_load.invoice_inbox WHERE CAST(invoice_uid AS NVARCHAR(50)) = @uid;

-- TRANSFORM
SELECT
  invoice_uid,
  parse_status,
  parsed_at,
  LEFT(extracted_text, 500) AS extracted_text_head,
  extracted_json
FROM dw_transform.invoice_document
WHERE CAST(invoice_uid AS NVARCHAR(50)) = @uid;

-- DW
SELECT * FROM dw.fact_document WHERE CAST(invoice_uid AS NVARCHAR(50)) = @uid;

-- Pipeline unificado
SELECT * FROM dw_load.vw_invoice_pipeline WHERE CAST(invoice_uid AS NVARCHAR(50)) = @uid;
GO