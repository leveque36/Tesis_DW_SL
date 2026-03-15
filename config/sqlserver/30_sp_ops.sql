USE tesis;
GO

-- 1) Listar últimas N ingestas
CREATE OR ALTER PROCEDURE dw_load.sp_invoice_last
  @top INT = 50
AS
BEGIN
  SET NOCOUNT ON;

  SELECT TOP (@top)
    invoice_uid, created_at, created_by_email, original_filename,
    status, error_message, airflow_run_id
  FROM dw_load.invoice_inbox
  ORDER BY created_at DESC;
END;
GO

-- 2) Marcar para re-procesar (la API o vos volvés a disparar el DAG)
CREATE OR ALTER PROCEDURE dw_load.sp_invoice_mark_retry
  @invoice_uid UNIQUEIDENTIFIER
AS
BEGIN
  SET NOCOUNT ON;

  UPDATE dw_load.invoice_inbox
  SET status = 'RECEIVED',
      error_message = NULL,
      airflow_run_id = NULL
  WHERE invoice_uid = @invoice_uid;

  SELECT @@ROWCOUNT AS affected;
END;
GO

-- 3) Setear ERROR manual (por debugging)
CREATE OR ALTER PROCEDURE dw_load.sp_invoice_set_error
  @invoice_uid UNIQUEIDENTIFIER,
  @error_message NVARCHAR(2000)
AS
BEGIN
  SET NOCOUNT ON;

  UPDATE dw_load.invoice_inbox
  SET status = 'ERROR',
      error_message = @error_message
  WHERE invoice_uid = @invoice_uid;

  SELECT @@ROWCOUNT AS affected;
END;
GO