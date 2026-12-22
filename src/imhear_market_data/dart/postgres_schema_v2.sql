ALTER TABLE dart_disclosures ALTER COLUMN payload TYPE JSON USING payload::json;
ALTER TABLE dart_outbox DROP CONSTRAINT dart_outbox_payload_check;
ALTER TABLE dart_outbox ADD CONSTRAINT dart_outbox_payload_check CHECK (json_typeof(payload::json) = 'object');
