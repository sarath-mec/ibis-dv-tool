--==================================================================================================================================================================
-- Microsoft SQL Server Metadata View
--------------------------------------------------------------------------------------------------------------------------------------------------------------------
DROP VIEW IF EXISTS dbo.__validate_metadata_view
GO
CREATE VIEW dbo.__validate_metadata_view AS
WITH
USER_TABLE_LIST AS
(
SELECT
  DB_NAME(DB_ID()) AS TABLE_CATALOG,
  S.NAME AS TABLE_SCHEMA,
  T.NAME AS TABLE_NAME
FROM SYS.TABLES T
     INNER JOIN SYS.SCHEMAS S
      ON (S.schema_id = T.schema_id )
WHERE T.IS_MS_SHIPPED = 0
AND T.TYPE = 'U' -- BASE_TABLE
AND T.NAME <> '__validate_metadata_view'
),
USER_TABLE_COLUMNS AS
(
SELECT
   T.TABLE_CATALOG, L.TABLE_SCHEMA, L.TABLE_NAME, C.ORDINAL_POSITION, C.COLUMN_NAME,
   CONCAT(
     CASE WHEN C.IS_NULLABLE = 'NO' THEN '*' ELSE '' END,
     C.DATA_TYPE,
     CASE
       WHEN C.DATA_TYPE IN ( N'binary', N'varbinary'                    ) THEN ( CASE C.CHARACTER_OCTET_LENGTH   WHEN -1 THEN N'(max)' ELSE CONCAT( N'(', C.CHARACTER_OCTET_LENGTH  , N')' ) END )
       WHEN C.DATA_TYPE IN ( N'char', N'varchar', N'nchar', N'nvarchar' ) THEN ( CASE C.CHARACTER_MAXIMUM_LENGTH WHEN -1 THEN N'(max)' ELSE CONCAT( N'(', C.CHARACTER_MAXIMUM_LENGTH, N')' ) END )
       WHEN C.DATA_TYPE IN ( N'datetime2', N'datetimeoffset'            ) THEN CONCAT( N'(', C.DATETIME_PRECISION, N')' )
       WHEN C.DATA_TYPE IN ( N'decimal', N'numeric'                     ) THEN CONCAT( N'(', C.NUMERIC_PRECISION , N',', C.NUMERIC_SCALE, N')' )
       ELSE ''
     END ) AS DATA_TYPE
FROM USER_TABLE_LIST L
     INNER JOIN INFORMATION_SCHEMA.TABLES T
      ON ( L.TABLE_CATALOG = T.TABLE_CATALOG AND L.TABLE_SCHEMA = T.TABLE_SCHEMA AND L.TABLE_NAME = T.TABLE_NAME )
     INNER JOIN INFORMATION_SCHEMA.COLUMNS C
      ON ( C.TABLE_CATALOG = T.TABLE_CATALOG AND C.TABLE_SCHEMA = T.TABLE_SCHEMA AND C.TABLE_NAME = T.TABLE_NAME )
),
USER_TABLE_PK_COLS AS
(
SELECT
   TC.CONSTRAINT_CATALOG AS TABLE_CATALOG, L.TABLE_SCHEMA, L.TABLE_NAME, C.ORDINAL_POSITION, C.COLUMN_NAME
FROM USER_TABLE_LIST L
     INNER JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE C
      ON ( L.TABLE_CATALOG = C.TABLE_CATALOG AND C.TABLE_SCHEMA = L.TABLE_SCHEMA AND C.TABLE_NAME = L.TABLE_NAME )
     INNER JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC
        ON ( TC.TABLE_CATALOG = C.TABLE_CATALOG AND TC.TABLE_SCHEMA = C.TABLE_SCHEMA AND TC.TABLE_NAME = C.TABLE_NAME AND C.CONSTRAINT_NAME = TC.CONSTRAINT_NAME )
WHERE TC.CONSTRAINT_TYPE = 'PRIMARY KEY'
)
SELECT
  C.TABLE_CATALOG AS [database],
  C.TABLE_SCHEMA AS [schema],
  C.TABLE_NAME AS [table],
  C.ORDINAL_POSITION AS [column_order],
  C.COLUMN_NAME AS [column],
  C.DATA_TYPE AS [data_type],
  PK.ORDINAL_POSITION AS [key_order],
  PK.COLUMN_NAME AS [key_column]
FROM USER_TABLE_COLUMNS C
     LEFT JOIN USER_TABLE_PK_COLS PK
     ON ( PK.TABLE_CATALOG = C.TABLE_CATALOG AND PK.TABLE_SCHEMA = C.TABLE_SCHEMA AND PK.TABLE_NAME = C.TABLE_NAME AND PK.COLUMN_NAME = C.COLUMN_NAME );
--------------------------------------------------------------------------------------------------------------------------------------------------------------------
