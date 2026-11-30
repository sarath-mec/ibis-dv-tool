# ibis-dv-tool

> [!NOTE]
> **Archived iteration.** This was the second version of my migration data-validation tooling, after
> [simple-dv-tool](https://github.com/sarath-mec/simple-dv-tool). Working on it led me to
> [reladiff](https://github.com/erezsh/reladiff), and the maintained successor built on it is
> **[diffdb-core](https://github.com/sarath-mec/diffdb-core)**. This repo is kept as a reference.

Validates a whole database after migration or replication: every source table is compared with its counterpart in the
target. It's built on [Ibis](https://ibis-project.org/), so each query is written once as an Ibis expression and compiled
to the SQL dialect of each backend. It was built for SQL Server / Postgres → BigQuery replication (e.g. Datastream / CDC),
but any Ibis backend should work.

## The core idea: COUNT, MIN and MAX

The same idea as [simple-dv-tool](https://github.com/sarath-mec/simple-dv-tool#why-count-min-and-max): instead of
copying rows between databases, compare **aggregate fingerprints** that every database computes the same way:

| Level | Metric |
|---|---|
| table | `COUNT(*)` |
| column (per batch) | `COUNT(DISTINCT c)`, `MIN(c)`, `MAX(c)` |

These functions work on **numeric, string and date/timestamp columns alike**. `MIN` and `MAX` give the smallest and
largest number, the first and last string in sort order, or the earliest and latest date. So one aggregate expression
covers every column of every table, whatever its type, with no per-type logic. `SUM` or `AVG` only work on numbers, and
hashes or checksums are written differently in every engine.

Ibis adds to this: the aggregate is written once (`t[c].nunique()`, `t[c].min()`, `t[c].max()`) and compiled to each
backend's SQL. The fingerprint therefore works for any source and target pair. Splitting into key-range batches
narrows a difference down to a column and a key range. Row-level comparison (detailed mode) is only used for tables
small enough to pull into pandas.

---

## How it works

The tool runs in two phases, and you review a YAML config between them.

```
             PHASE 1 · ValidateTables                              PHASE 2 · ValidateData (per table)
 ┌─────────────────────────────────────────────┐        ┌───────────────────────────────────────────────────┐
 │ metadata view (src)   metadata view (tgt)   │        │ alias columns  →  row counts  →  pick method      │
 │        │                     │              │        │                                     │             │
 │        └─ ignore rules ──────┘              │  YAML  │      ┌──────────── detailed ────────┴── summary ──┐│
 │                 │                           │ ─────▶ │      │ pull rows, align dtypes,      │ COUNT DIST, ││
 │   trim prefix/suffix → fuzzy match tables   │ review │      │ join on PK, cell diff         │ MIN, MAX    ││
 │   trim prefix/suffix → fuzzy match columns  │        │      └──────── optionally batched on a key ───────┘│
 │   sanity checks (PK, unmatched, ignored)    │        │                       │                           │
 │   (optional) row counts → validation method │        │      diff rows + drill-down SQL                   │
 └─────────────────┬───────────────────────────┘        └───────────────────────┬───────────────────────────┘
                   ▼                                                            ▼
     __mapped_tables_<run_id>                                     __data_validation_<run_id>
     __mapped_columns_<run_id>          (all result tables are written to the TARGET database)
```

### Phase 1: Map source to target (`ValidateTables.generate_table_column_mappings`)

**1. Read metadata the same way everywhere.**
Each database gets a view, `__validate_metadata_view` (see `metadata_views/`), with the same columns:

| database | schema* | table | column_order | column | data_type | key_order | key_column |
|---|---|---|---|---|---|---|---|

`*` `schema` only exists where the backend has one: present for SQL Server and Postgres, absent for BigQuery, where the
dataset counts as the database. Primary-key columns come from `INFORMATION_SCHEMA` constraints, and NOT NULL columns get
a `*` prefix on their data type. `get_metadata_df()` reads the view and groups it into one row per table holding
`{column: {key_flag, data_type, col_ignore}}`. Because every backend exposes the same view, the rest of the code doesn't
need to know which database it's talking to.

**2. Apply the ignore rules.** Ignored items are flagged rather than dropped, so the reason shows up in the output.
* `ignore_tbls`: `[database.][schema.]table` prefixes
* `ignore_cols`: `[[database.][schema.]table.]column`; a bare column name applies to every table
* `ignore_dtypes`: e.g. `xml`
* The tool's own result tables (`__mapped_*`, `__data_validation*`) are always excluded.

**3. Fuzzy-match tables, then columns** (`_trim_fuzzy_match`).
* Configured prefixes and suffixes are stripped from names on each side first (`tbl_trim_prefix`, `col_trim_suffix`, …).
  For example, the replica table `sales_orders` with prefix `sales_` stripped becomes `orders` and matches `sales.orders`.
* Each target name is matched to the most similar remaining source name using `fuzzywuzzy.extractOne`, and only scores
  **above 80** are accepted. A matched source name is removed from the pool, so it can't be matched twice.
* The two sides are **full-outer-joined**. Target tables with no match are labelled `<Unknown Table n>`, and unmatched
  columns `<Unknown Column n>`, so nothing silently disappears.
* Table names must be unique within each side, because matching is on the bare table name.

**4. Check each table pair** (`_check_table_column_mappings`). Each problem is recorded as a comment on the table or column:

| Condition | Result |
|---|---|
| table ignored by config | `[IGNORE]`, skipped |
| no counterpart table | `[ERROR] Source & Target Table Not Matching` |
| column ignored | `[IGNORE]`, column dropped |
| column with no counterpart (or missing type/key info) | `[WARNING] … Column Not Matching`, column dropped |
| source table has no primary key | `[ERROR] Primary Key missing` (row-level matching needs a key) |
| a key column was dropped above | `[ERROR] Source Key Columns are not matching` |

**5. (Optional) Choose a validation method.** With `determine_validation_method=True`, a `ValidateData` object is created
for every valid table pair. It runs `COUNT(*)` on both sides and applies the decision rules in Phase 2, step 2, without
running any validation yet.

**6. Save the mapping and produce YAML.** The mapping is written to `__mapped_tables_<run_id>` and
`__mapped_columns_<run_id>` in the target. `generate_yaml_config()` / `fetch_yaml_config(run_id)` turn it into a list with
one entry per table. Anything that failed is marked `<[ERROR] …>`, so you can fix it by hand or filter it out with
`show_errors=False`.

```yaml
- src_db_table: SourceDb.sales.orders
  tgt_db_table: my_dataset.sales_orders
  validation_method: summary
  summary_batches: 10
  src_batch_split_key: order_id
  src_key_cols: [order_id]
  src_matched_cols:                       # source expression -> target column
    order_id: order_id
    CAST(rowguid AS VARCHAR(100)): rowguid    # keys can be edited into SQL expressions
    order_date: order_date
```

### Phase 2: Validate data (`ValidateData.auto_data_validation`)

**1. Wrap both tables with positional aliases** (`get_ibis_table`).
Both sides are wrapped as `SELECT <src_expr_0> AS col0, <src_expr_1> AS col1, … FROM table`, and the target uses the
matching target columns in the same order. From then on the code only works with `col0…colN`. This has three benefits:
the names on both sides always line up, reserved or awkward column names are harmless, and a source "column" can be any
SQL expression, such as a cast that normalises a GUID or a trimmed string.

**2. Count rows and choose a method** (`set_validation_method`). Defaults: `detailed_row_limit=100000`,
`batches_threshold=5`, `summary_batches=10`.

```
src rows == 0                                    → skip      ("[ERROR] No Data in Source")
method != summary and rows < limit                → detailed, whole table in one pass
method != summary and rows < limit × threshold    → detailed, ceil(rows / limit) batches
  (or method forced to 'detailed')
otherwise                                        → summary,  summary_batches batches (none if ≤ 1)
```

The first result row is always a full-table `COUNT(*)` comparison (`[SUCCESS] Counts Match` or `[WARNING] Count Mismatch`).

**3. Choose the batch split key** (`set_batch_split_key`).
* Use the key you set (`src_batch_split_key`), if any.
* With a single primary-key column, use that column.
* With a composite primary key, run `COUNT(DISTINCT)` on each key column and use the one with the highest cardinality.

**4. Build key ranges of similar size** (`_get_batch_splits`). This is one Ibis query on the source:

```
key_rows      = GROUP BY split_key → key_count
batch_stamped = batch = CAST( SUM(key_count) OVER (ORDER BY split_key ROWS UNBOUNDED PRECEDING) / approx_split_size AS INT )
batch_limits  = GROUP BY batch → batch_rows, MIN(split_key) AS lower_limit, MAX(split_key) AS upper_limit
```

`approx_split_size` is `src_rows / batch_count`, rounded to the nearest 100. Because rows are grouped by key value before
the running sum, all rows with the same key value land in the same batch. Each batch is then a `BETWEEN lower AND upper`
filter, applied to **both** sides. `docs/batching-logic.sql` holds the SQL prototypes for this, including a
composite-key variant that uses `ROW_NUMBER` and per-key-part lower/upper predicates.

**5a. Detailed mode: compare rows** (`_df_detailed_comparison`). For the whole table or each batch:
1. Pull the aliased rows from both sides into pandas.
2. **Align data types** (`_convert_and_match_dtypes`). Run `convert_dtypes()` on both frames. If one side's timestamps
   have a timezone and the other's don't, give the naive side the same timezone. Where the dtypes still differ, cast the
   source to the target's dtype, or the target to the source's when the target column is `object`.
3. **Match on the key.** Index both frames by the key columns and compare how many times each key appears on each side:
   * `Row: Source Only Keys`: missing in the target
   * `Row: Target Only Keys`: extra in the target
   * `Row: Duplicate Keys`: appears more than once on either side
4. **Compare cells** for keys that appear exactly once on each side. Cells differ if `src != tgt`, except that two NULLs
   count as equal. Each difference becomes a `Row: Column Diff` row with the key, column, source value and target value.

**5b. Summary mode: compare aggregates, the core idea** (`summary_data_validation`). For the whole table or each batch, run one
aggregate query per side that computes `COUNT(DISTINCT colN)`, `MIN(colN)` and `MAX(colN)` for every column. The query
runs inside each database, so no rows are pulled. The two single-row results are aligned the same way as above and
reshaped into `(metric, column)` pairs. Each pair that differs becomes a `Summary Metric: Column Diff` row.

**6. Add drill-down SQL** (`_enrich_key_sql`). Each difference row gets a `src_sql` and `tgt_sql` you can paste and run:
* detailed: `SELECT <all aliased cols> FROM table WHERE key1 = … AND key2 = …`. Values are quoted according to the key's
  dtype.
* summary: `SELECT MAX(col) FROM table WHERE split_key BETWEEN …`

**7. Combine and save** (`validate_src_tgt_data`). The tool loops over the YAML list. If a table raises an exception, it
is recorded as a `[EXCEPTION]` row and the run continues with the next table. Everything is written to
`__data_validation_<run_id>` in the target:

| batch | comment | src_table | src_column | tgt_table | tgt_column | keys | src_value | tgt_value | src_sql | tgt_sql | alias_column |
|---|---|---|---|---|---|---|---|---|---|---|---|

---

## Usage

```bash
pip install -r requirements.txt        # SQL Server also needs the msodbcsql18 driver
export SRC_HOST=... SRC_DATABASE=... SRC_USER=... SRC_PASSWORD=...
export TGT_PROJECT=my-project TGT_DATASET=my_dataset
gcloud auth application-default login
```

1. Create `__validate_metadata_view` in both databases from `metadata_views/`. For BigQuery, replace `[DATASET]`.
2. Open `Compare.ipynb`: connect → generate mappings → review YAML → validate all tables, or a single one.

```python
from Validate import ValidateTables, ValidateData, fetch_yaml_config, validate_src_tgt_data

mapper = ValidateTables(src_con, tgt_con,
                        src_config={"ignore_dtypes": ["xml"]},
                        tgt_config={"tbl_trim_prefix": ["sales_"], "ignore_cols": ["datastream_metadata"]},
                        validation_method="auto")
mapper.generate_table_column_mappings(determine_validation_method=True)

configs = fetch_yaml_config(mapper.run_id, tgt_con, show_errors=False, yaml_format=False)
df = validate_src_tgt_data(src_con, tgt_con, configs)          # all tables

ValidateData(src_con, tgt_con, yaml_config=configs[0]).summary_data_validation(summary_batches=20)  # one table, forced mode
```

**`src_config` / `tgt_config` keys:** `tbl_trim_prefix`, `tbl_trim_suffix`, `col_trim_prefix`, `col_trim_suffix`,
`ignore_tbls`, `ignore_cols`, `ignore_dtypes`.

## Layout

| Path | |
|------|--|
| `Validate.py` | module-level helpers, `ValidateTables` (Phase 1) and `ValidateData` (Phase 2) |
| `Compare.ipynb` | step-by-step driver notebook |
| `metadata_views/` | `__validate_metadata_view` DDL for BigQuery, Postgres and SQL Server |
| `docs/batching-logic.sql` | SQL prototypes of single-key and composite-key batching |

## Known issues

These are left as they were, since the project is archived:
* The batch label and the summary drill-down SQL print `BETWEEN lower_limit AND lower_limit`; the second bound should
  be `upper_limit`. The actual batch filter is correct.
* The drill-down SQL for boolean keys has a stray quote (`IS TRUE'`).
* Summary mode compares `COUNT(DISTINCT)`, `MIN` and `MAX`, but not per-column NULL counts or per-batch row counts.
  Only the full-table row count is checked.
* Every result table name has a `run_id` suffix, so the target database fills up with result tables over time.

## Limitations (and why it moved on)

* Detailed mode pulls rows into pandas, so it's limited by memory. Summary mode only tells you **which batch and column**
  differ, not which rows.
* Batch boundaries are fixed up front. Finding the exact differing rows in a large table needs manual drill-down.
* Those gaps are what **checksum bisection** solves: hash key ranges on both sides and recursively split only the ranges
  that differ. That's the approach of reladiff and [diffdb-core](https://github.com/sarath-mec/diffdb-core).
