
-- =========================================================
-- M02 : CATALOG INVENTORY
-- Source : SYSTEM.INFORMATION_SCHEMA.CATALOGS
-- =========================================================

SELECT
    CATALOG_NAME,
    CATALOG_OWNER,
    COMMENT,
    CREATED,
    LAST_ALTERED
FROM system.information_schema.catalogs
WHERE CATALOG_NAME <> '__databricks_internal'
ORDER BY CATALOG_NAME;
