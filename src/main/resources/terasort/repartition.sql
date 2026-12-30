-- Hash the random TeraSort keys to spread rows evenly across shuffle partitions.
-- The checksum keeps both columns in the shuffle and the aggregate returns one row to the driver.
SELECT count(*) AS rows_out, sum(hash(key, value)) AS row_checksum
FROM (
  SELECT key, value
  FROM ${TERASORT_TABLE}
  -- Use spark.sql.shuffle.partitions as the initial partition count without sorting the rows.
  DISTRIBUTE BY key
) shuffled;
