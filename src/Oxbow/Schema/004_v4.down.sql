DELETE FROM {{schema}}.{{prefix}}migration WHERE version = 4;

DROP FUNCTION {{schema}}.{{prefix}}job_retry(bigint);
DROP FUNCTION {{schema}}.{{prefix}}job_cancel(bigint);
DROP FUNCTION {{schema}}.{{prefix}}job_insert(text, jsonb, integer, text, integer, timestamptz, text[], jsonb, text);
