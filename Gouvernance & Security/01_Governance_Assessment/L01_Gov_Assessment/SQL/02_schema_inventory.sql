
-- =========================================================
-- M03 : SCHEMA INVENTORY
-- =========================================================

SELECT
    CATALOG_NAME,
    SCHEMA_NAME,
    SCHEMA_OWNER,
    COMMENT,
    CREATED,
    LAST_ALTERED
FROM system.information_schema.schemata
WHERE CATALOG_NAME <> '__databricks_internal'
ORDER BY
    CATALOG_NAME,
    SCHEMA_NAME;
