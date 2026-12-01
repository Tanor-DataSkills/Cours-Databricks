
-- =========================================================
-- M04 : TABLE AND VIEW INVENTORY
-- =========================================================

SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    TABLE_TYPE,
    IS_INSERTABLE_INTO,
    COMMIT_ACTION,
    CREATED,
    LAST_ALTERED,
    LAST_ALTERED_BY,
    COMMENT
FROM system.information_schema.tables
WHERE TABLE_CATALOG <> '__databricks_internal'
ORDER BY
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME;
