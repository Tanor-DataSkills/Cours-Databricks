
-- =========================================================
-- M07A : CATALOG PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.catalog_privileges
ORDER BY catalog_name, grantee, privilege_type;

-- =========================================================
-- M07B : SCHEMA PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.schema_privileges
ORDER BY catalog_name, schema_name, grantee;

-- =========================================================
-- M07C : TABLE PRIVILEGES
-- =========================================================

SELECT *
FROM system.information_schema.table_privileges
ORDER BY
    table_catalog,
    table_schema,
    table_name,
    grantee;

-- =========================================================
-- M07D : ROW FILTERS
-- =========================================================

SELECT *
FROM system.information_schema.row_filters;

-- =========================================================
-- M07E : COLUMN MASKS
-- =========================================================

SELECT *
FROM system.information_schema.column_masks;
