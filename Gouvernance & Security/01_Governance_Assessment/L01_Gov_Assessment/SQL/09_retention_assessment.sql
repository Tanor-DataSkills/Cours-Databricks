
-- =========================================================
-- M10A : TABLES AND STORAGE FORMATS
-- =========================================================

SELECT
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME,
    TABLE_TYPE,
    DATA_SOURCE_FORMAT,
    STORAGE_PATH,
    COMMENT
FROM system.information_schema.tables
WHERE TABLE_CATALOG <> '__databricks_internal'
ORDER BY
    TABLE_CATALOG,
    TABLE_SCHEMA,
    TABLE_NAME;

-- =========================================================
-- M10B : TABLE OPTIONS / PROPERTIES
-- Vérifier la disponibilité de cette vue dans le workspace
-- =========================================================

SHOW TABLES IN system.information_schema;

-- =========================================================
-- M10C : DETAIL OF A SELECTED TABLE
-- À exécuter individuellement sur une table Delta
-- =========================================================

-- DESCRIBE DETAIL catalog_name.schema_name.table_name;

-- =========================================================
-- M10D : TABLE HISTORY
-- À exécuter individuellement sur une table Delta
-- =========================================================

-- DESCRIBE HISTORY catalog_name.schema_name.table_name LIMIT 20;

-- =========================================================
-- M10E : TABLE PROPERTIES
-- À exécuter individuellement sur une table Delta
-- =========================================================

-- SHOW TBLPROPERTIES catalog_name.schema_name.table_name;
