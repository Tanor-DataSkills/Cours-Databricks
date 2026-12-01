
-- =========================================================
-- M06A : CATALOG TAGS
-- =========================================================

SELECT *
FROM system.information_schema.catalog_tags
ORDER BY catalog_name, tag_name;

-- =========================================================
-- M06B : SCHEMA TAGS
-- =========================================================

SELECT *
FROM system.information_schema.schema_tags
ORDER BY catalog_name, schema_name, tag_name;

-- =========================================================
-- M06C : TABLE TAGS
-- =========================================================

SELECT *
FROM system.information_schema.table_tags
ORDER BY catalog_name, schema_name, table_name, tag_name;

-- =========================================================
-- M06D : COLUMN TAGS
-- =========================================================

SELECT *
FROM system.information_schema.column_tags
ORDER BY
    catalog_name,
    schema_name,
    table_name,
    column_name,
    tag_name;
