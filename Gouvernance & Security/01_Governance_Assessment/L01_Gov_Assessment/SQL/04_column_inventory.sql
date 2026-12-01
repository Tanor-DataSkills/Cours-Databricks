
-- =========================================================
-- M05 : COLUMN INVENTORY
-- =========================================================

SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    COLUMN_NAME,
    ORDINAL_POSITION,
    DATA_TYPE,
    FULL_DATA_TYPE,
    IS_NULLABLE,
    COLUMN_DEFAULT,
    COMMENT
FROM system.information_schema.columns
WHERE TABLE_CATALOG <> '__databricks_internal'
ORDER BY
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    ORDINAL_POSITION;
