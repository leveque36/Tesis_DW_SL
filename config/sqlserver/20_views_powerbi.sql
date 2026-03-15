USE dw_transform;

CREATE TABLE IF NOT EXISTS invoice_document (
  invoice_uid CHAR(36) NOT NULL,
  extracted_text LONGTEXT NULL,
  extracted_json JSON NULL,
  parse_status VARCHAR(30) NOT NULL DEFAULT 'PARSED',
  parsed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,

  PRIMARY KEY (invoice_uid)
);
