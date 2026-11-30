--==================================================================================================================================================================
-- Postgres Metadata View
--------------------------------------------------------------------------------------------------------------------------------------------------------------------
CREATE OR REPLACE VIEW __validate_metadata_view AS
WITH
USER_TABLE_COLUMNS AS
(
SELECT
   T.TABLE_CATALOG, T.TABLE_SCHEMA, T.TABLE_NAME, C.ORDINAL_POSITION, C.COLUMN_NAME,
   CASE WHEN C.IS_NULLABLE = 'NO' THEN '*' ELSE '' END || C.DATA_TYPE AS DATA_TYPE
FROM INFORMATION_SCHEMA.TABLES T
     INNER JOIN INFORMATION_SCHEMA.COLUMNS C
      ON ( C.TABLE_CATALOG = T.TABLE_CATALOG AND C.TABLE_SCHEMA = T.TABLE_SCHEMA AND C.TABLE_NAME = T.TABLE_NAME )
WHERE T.TABLE_TYPE = 'BASE TABLE'
and T.TABLE_SCHEMA not in ('information_schema', 'pg_catalog')
),
USER_TABLE_PK_COLS AS
(
SELECT
   TC.CONSTRAINT_CATALOG AS TABLE_CATALOG, C.TABLE_SCHEMA, C.TABLE_NAME, C.ORDINAL_POSITION, C.COLUMN_NAME
FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE C
     INNER JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC
        ON ( TC.TABLE_CATALOG = C.TABLE_CATALOG AND TC.TABLE_SCHEMA = C.TABLE_SCHEMA AND TC.TABLE_NAME = C.TABLE_NAME AND C.CONSTRAINT_NAME = TC.CONSTRAINT_NAME )
WHERE TC.CONSTRAINT_TYPE = 'PRIMARY KEY'
)
select
  C.TABLE_CATALOG AS database,
  C.TABLE_SCHEMA as schema,
  C.TABLE_NAME AS table,
  C.ORDINAL_POSITION AS column_order,
  C.COLUMN_NAME AS column,
  C.DATA_TYPE AS data_type,
  PK.ORDINAL_POSITION AS key_order,
  PK.COLUMN_NAME AS key_column
FROM USER_TABLE_COLUMNS C
     LEFT JOIN USER_TABLE_PK_COLS PK
     ON ( PK.TABLE_CATALOG = C.TABLE_CATALOG AND PK.TABLE_SCHEMA = C.TABLE_SCHEMA AND PK.TABLE_NAME = C.TABLE_NAME AND PK.COLUMN_NAME = C.COLUMN_NAME );
--------------------------------------------------------------------------------------------------------------------------------------------------------------------
