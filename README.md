# ibis-dv-tool

> [!NOTE]
> **Archived iteration.** This was the second version of my migration data-validation tooling, after
> [simple-dv-tool](https://github.com/sarath-mec/simple-dv-tool). Working on it led me to
> [reladiff](https://github.com/erezsh/reladiff), and the maintained successor built on it is
> **[diffdb-core](https://github.com/sarath-mec/diffdb-core)**. This repo is kept as a reference.

Database-wide source vs target validation built on [Ibis](https://ibis-project.org/). It writes each query once as an Ibis
expression, and Ibis compiles it to SQL for every supported backend. It was built for SQL Server / Postgres → BigQuery
replication (e.g. Datastream / CDC), but any Ibis backend should work.

## What it does

```
 metadata view (src)          metadata view (tgt)
        │                             │
        └────── ValidateTables ───────┘   1. fuzzy-map tables & columns, pick validation method
                      │
             __mapped_tables_<run_id>      (written to target DB)
             __mapped_columns_<run_id>
                      │
               YAML config  ◀── review / hand-edit
                      │
                ValidateData               2. per table: detailed or summary, batched on a key
                      │
             __data_validation_<run_id>    (written to target DB)
```

### 1. Schema mapping across a whole database: `ValidateTables`

* A small **metadata view** (`metadata_views/*.sql`) is created in each database. It exposes
  `database | schema | table | column_order | column | data_type | key_order | key_column` in the same shape everywhere,
  so one code path handles SQL Server, Postgres and BigQuery. Primary keys are read from the view.
* Source and target tables are paired by **fuzzy matching** (`fuzzywuzzy`) after configurable trimming, e.g.
  `tbl_trim_prefix: ['sales_']` makes target `sales_orders` match source `sales.orders`. Columns are paired the same way.
* `ignore_tbls`, `ignore_cols` and `ignore_dtypes` skip noise such as `xml` columns or CDC metadata columns.
* Every table and column gets a comment saying why it is unmapped, ignored or keyless. The mapping is saved to the target
  DB and turned into a **YAML config**, one entry per table, that you can review and edit:

```yaml
- src_db_table: SourceDb.sales.orders
  tgt_db_table: my_dataset.sales_orders
  validation_method: summary
  summary_batches: 10
  src_batch_split_key: order_id
  src_key_cols: [order_id]
  src_matched_cols:            # source expression -> target column
    order_id: order_id
    CAST(rowguid AS VARCHAR(100)): rowguid
    order_date: order_date
```

### 2. Data validation per table: `ValidateData`

* **Column aliasing.** Both sides are wrapped as `SELECT <expr> AS colN ...`. This means source keys can be arbitrary SQL
  expressions (casts, trims) and odd or reserved column names are safe.
* **Choosing the method automatically** (`validation_method: auto`), based on the source row count:
  * fewer than `detailed_row_limit` rows → **detailed**, one shot
  * fewer than `detailed_row_limit × batches_threshold` rows → **detailed**, batched
  * otherwise → **summary** with `summary_batches` batches
* **Detailed:** rows are pulled from both sides, data types are aligned in pandas, rows are joined on the primary key,
  and you get missing/extra rows plus cell-level differences.
* **Summary:** per batch, it compares `COUNT(DISTINCT)`, `MIN` and `MAX` per column, plus row counts.
* **Batching:** the split key is the key column with the highest cardinality, or one you set. Cumulative key counts
  (a window `SUM` over the key) cut the source into roughly equal key ranges, and the same ranges are applied to the
  target. `docs/batching-logic.sql` has the SQL prototypes for this, including a composite-key variant.
* **Drill-down SQL.** Every difference row has `src_sql` and `tgt_sql` that re-query exactly that key or batch on each side.

## Usage

```bash
pip install -r requirements.txt        # SQL Server also needs the msodbcsql18 driver
export SRC_HOST=... SRC_DATABASE=... SRC_USER=... SRC_PASSWORD=...
export TGT_PROJECT=my-project TGT_DATASET=my_dataset
gcloud auth application-default login
```

1. Create the metadata view in both databases. Use the matching file in `metadata_views/`, and for BigQuery replace
   `[DATASET]` with your dataset.
2. Open `Compare.ipynb` and run the steps: connect → generate mappings → review YAML → validate all tables
   (or a single one).

```python
from Validate import ValidateTables, fetch_yaml_config, validate_src_tgt_data

mapper = ValidateTables(src_con, tgt_con, src_config={"ignore_dtypes": ["xml"]}, validation_method="auto")
mapper.generate_table_column_mappings(determine_validation_method=True)
configs = fetch_yaml_config(mapper.run_id, tgt_con, show_errors=False, yaml_format=False)
df = validate_src_tgt_data(src_con, tgt_con, configs)
```

## Layout

| Path | |
|------|--|
| `Validate.py` | `ValidateTables` (mapping), `ValidateData` (validation), helper functions |
| `Compare.ipynb` | step-by-step driver notebook |
| `metadata_views/` | metadata view DDL for BigQuery, Postgres, SQL Server |
| `docs/batching-logic.sql` | SQL prototypes of single-key and composite-key batching |

## Limitations (and why it moved on)

* Detailed mode pulls rows into pandas, so it's limited by memory. Summary mode only tells you which batch differs.
* Batch boundaries are fixed up front. Finding the exact differing rows in a large table needs manual drill-down.
* Those gaps are what **checksum bisection** solves: hash key ranges on both sides and recursively split only the ranges
  that differ. That's the approach of reladiff and [diffdb-core](https://github.com/sarath-mec/diffdb-core).
