
-- =========================================================
-- M08 : ABAC POLICY DEFINITIONS
-- =========================================================

SELECT *
FROM system.information_schema.abac_policy_definitions
ORDER BY catalog_name;

-- =========================================================
-- TAGS AND POLICY COVERAGE
-- =========================================================

SELECT
    t.table_catalog,
    t.table_schema,
    t.table_name,
    COUNT(DISTINCT t.tag_name) AS tag_count
FROM system.information_schema.table_tags t
GROUP BY
    t.table_catalog,
    t.table_schema,
    t.table_name
ORDER BY
    t.table_catalog,
    t.table_schema,
    t.table_name;
