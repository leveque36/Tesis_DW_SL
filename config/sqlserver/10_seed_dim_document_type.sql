USE dw_load;

CREATE TABLE IF NOT EXISTS invoice_inbox (
  invoice_uid CHAR(36) NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  created_by_email VARCHAR(200) NULL,

  original_filename VARCHAR(255) NOT NULL,
  content_type VARCHAR(100) NULL,
  file_ext VARCHAR(10) NULL,
  file_path VARCHAR(500) NOT NULL,
  file_sha256 CHAR(64) NOT NULL,

  status VARCHAR(30) NOT NULL DEFAULT 'RECEIVED',
  error_message TEXT NULL,

  airflow_dag_id VARCHAR(200) NULL,
  airflow_run_id VARCHAR(200) NULL,

  PRIMARY KEY (invoice_uid),
  UNIQUE KEY uk_file_sha256 (file_sha256),
  INDEX idx_status_created_at (status, created_at)
);
