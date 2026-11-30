-- Prototype SQL (BigQuery) for the batching ideas used by ValidateData._get_batch_splits():
--   * "First Key Logic": cumulative key counts -> approx equal batches on a single key
--   * "Two Key Logic"  : ROW_NUMBER batches on a composite key, with lower/upper bound predicates per key part
-- Each query also checks that every row falls into exactly one batch.
--================================================================================================================================
--
-- Two Key Logic
--
WITH row_base AS
(
SELECT
  SalesOrderNumber,
  SalesOrderLineNumber,
  ROW_NUMBER() OVER(ORDER BY SalesOrderNumber,SalesOrderLineNumber) AS row_num
FROM my-project.my_dataset.FactInternetSales
),
row_batch AS
(
SELECT
  SalesOrderNumber,
  SalesOrderLineNumber,
  row_num,
  CAST(CEIL(row_num/1000) AS INT64) AS batch
FROM row_base
),
batch_group AS (
SELECT
  batch,
  MIN(row_num) AS min_row_num,
  COUNT(*) AS batch_rows
FROM row_batch
GROUP BY batch
),
min_batch AS
(
SELECT
  g.batch,
  r.SalesOrderNumber AS LOWER_SalesOrderNumber,
  r.SalesOrderLineNumber AS LOWER_SalesOrderLineNumber,
  g.batch_rows
FROM row_batch r,
     batch_group g
WHERE r.row_num = g.min_row_num
),
batch_limits AS
(
SELECT
  batch AS batch_new,
  batch_rows,
  LOWER_SalesOrderNumber,
  LEAD(LOWER_SalesOrderNumber) OVER(ORDER BY batch) AS UPPER_SalesOrderNumber,
  LOWER_SalesOrderLineNumber,
  LEAD(LOWER_SalesOrderLineNumber) OVER(ORDER BY batch) AS UPPER_SalesOrderLineNumber
FROM min_batch
),
output AS
(
SELECT
   *,
  ARRAY(( SELECT AS STRUCT batch, COUNT(*)  AS num_rows, ARRAY_AGG(STRUCT(SalesOrderNumber,SalesOrderLineNumber)) AS keys
          FROM row_batch
          WHERE SalesOrderNumber >= LOWER_SalesOrderNumber AND ( SalesOrderNumber <= UPPER_SalesOrderNumber OR UPPER_SalesOrderNumber IS NULL ) --Filter First Col
          AND CASE
                  WHEN SalesOrderNumber > LOWER_SalesOrderNumber AND ( SalesOrderNumber < UPPER_SalesOrderNumber OR UPPER_SalesOrderNumber IS NULL ) THEN TRUE --Between First Col
                  WHEN LOWER_SalesOrderNumber = UPPER_SalesOrderNumber AND SalesOrderLineNumber >= LOWER_SalesOrderLineNumber AND SalesOrderLineNumber < UPPER_SalesOrderLineNumber THEN TRUE
                  WHEN SalesOrderNumber = UPPER_SalesOrderNumber AND SalesOrderLineNumber <  UPPER_SalesOrderLineNumber THEN TRUE  --Upper Limit Equal
                  WHEN SalesOrderNumber = LOWER_SalesOrderNumber AND SalesOrderLineNumber >= LOWER_SalesOrderLineNumber THEN TRUE --Lower Limit Equal
                ELSE FALSE
                END
          GROUP BY batch)) AS result
FROM batch_limits
)
SELECT output.* EXCEPT(result),
       filtered.batch, filtered.num_rows
FROM output
     JOIN UNNEST(result) AS filtered
ORDER BY output.batch_new, filtered.batch
--================================================================================================================================
          AND CASE
                  --WHEN SalesOrderNumber < LOWER_SalesOrderNumber OR  SalesOrderNumber > UPPER_SalesOrderNumber THEN FALSE -- Moved to Main First Col Filter
                  WHEN SalesOrderNumber > LOWER_SalesOrderNumber AND ( SalesOrderNumber < UPPER_SalesOrderNumber OR UPPER_SalesOrderNumber IS NULL ) THEN TRUE --Between First Col
                  WHEN SalesOrderNumber = LOWER_SalesOrderNumber AND SalesOrderLineNumber = LOWER_SalesOrderLineNumber THEN TRUE -- All Lower match
                  WHEN LOWER_SalesOrderNumber = UPPER_SalesOrderNumber AND SalesOrderLineNumber > LOWER_SalesOrderLineNumber AND SalesOrderLineNumber < UPPER_SalesOrderLineNumber THEN TRUE
                  WHEN SalesOrderNumber = LOWER_SalesOrderNumber AND SalesOrderLineNumber >  LOWER_SalesOrderLineNumber THEN TRUE --Lower Limit Equal
                  --WHEN SalesOrderNumber = LOWER_SalesOrderNumber AND SalesOrderLineNumber <  LOWER_SalesOrderLineNumber THEN FALSE
                  WHEN SalesOrderNumber = UPPER_SalesOrderNumber AND SalesOrderLineNumber <  UPPER_SalesOrderLineNumber THEN TRUE  --Upper Limit Equal
                  --WHEN SalesOrderNumber = UPPER_SalesOrderNumber AND SalesOrderLineNumber >= UPPER_SalesOrderLineNumber THEN FALSE
                ELSE FALSE
                END
--================================================================================================================================
--
-- First Key Logic
--
WITH
key_grouped AS
(
SELECT ProductKey, COUNT(*) key_count
FROM my-project.my_dataset.FactProductInventory
GROUP BY ProductKey
),
batch_size AS
(
SELECT
  CAST(SUM(key_count)/10 AS INT64) AS approx_rows
FROM key_grouped
),
batch_stamped AS
(
SELECT
  ProductKey,
  key_count,
  CAST(CEIL(SUM(key_count) OVER(ORDER BY ProductKey)/approx_rows) AS INT64) AS batch
FROM key_grouped,
     batch_size
),
batch_limits AS
(
SELECT
  batch,
  SUM(key_count) AS batch_rows,
  MIN(ProductKey) AS lower_limit,
  MAX(ProductKey) AS upper_limit
FROM batch_stamped
GROUP BY batch
),
output AS
(
SELECT
   *,
  ARRAY(( SELECT AS STRUCT batch AS found_batch, SUM(key_count) AS found_rows, ARRAY_AGG(ProductKey) AS found_keys
          FROM batch_stamped
          WHERE ProductKey BETWEEN lower_limit AND upper_limit
          GROUP BY batch)) AS result
FROM batch_limits
)
SELECT output.* EXCEPT(result),
       filtered.found_batch, filtered.found_rows
FROM output
     JOIN UNNEST(result) AS filtered
ORDER BY output.batch, filtered.found_batch
--================================================================================================================================
