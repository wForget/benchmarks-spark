-- Deterministic hashing assigns the same rows to the hot key in every iteration.
WITH fact AS (
  SELECT key, value,
         -- Route about 90% of rows to key 0 and spread the rest across keys 1 through 65535.
         CASE WHEN pmod(xxhash64(value), 100) < 90 THEN 0L
              ELSE 1L + pmod(xxhash64(key), 65535L) END AS join_key
  FROM ${TERASORT_TABLE}
)
-- Request a sort-merge join so broadcasting the small dimension cannot bypass the shuffle.
-- The count and checksum should match repartition.sql. hot_rows measures the actual skew.
SELECT /*+ MERGE(f, d) */
       count(*) AS rows_out,
       sum(hash(f.key, f.value)) AS row_checksum,
       sum(CASE WHEN d.id = 0 THEN 1 ELSE 0 END) AS hot_rows
-- Each dimension key occurs once, so every fact row produces exactly one match.
FROM fact f JOIN range(0, 65536, 1, 8) d ON f.join_key = d.id;
