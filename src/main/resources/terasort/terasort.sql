CREATE TABLE terasort_sink.noop_table
USING noop
AS
SELECT key, value FROM ${TERASORT_TABLE} ORDER BY key;
