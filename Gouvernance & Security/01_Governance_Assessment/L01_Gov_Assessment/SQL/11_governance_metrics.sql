
-- =========================================================
-- M12A : TABLE DOCUMENTATION COVERAGE
-- =========================================================

SELECT
    COUNT(*) AS total_tables,
    SUM(
        CASE
            WHEN COMMENT IS NOT NULL
             AND TRIM(COMMENT) <> ''
            THEN 1 ELSE 0
        END
    ) AS documented_tables,
    SUM(
        CASE
            WHEN COMMENT IS NULL
              OR TRIM(COMMENT) = ''
            THEN 1 ELSE 0
        END
    ) AS undocumented_tables,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN COMMENT IS NOT NULL
                 AND TRIM(COMMENT) <> ''
                THEN 1 ELSE 0
            END
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS documentation_coverage_pct
FROM system.information_schema.tables
WHERE TABLE_CATALOG <> '__databricks_internal';

-- =========================================================
-- M12B : COLUMN DOCUMENTATION COVERAGE
-- =========================================================

SELECT
    COUNT(*) AS total_columns,
    SUM(
        CASE
            WHEN COMMENT IS NOT NULL
             AND TRIM(COMMENT) <> ''
            THEN 1 ELSE 0
        END
    ) AS documented_columns,
    ROUND(
        100.0 * SUM(
            CASE
                WHEN COMMENT IS NOT NULL
                 AND TRIM(COMMENT) <> ''
                THEN 1 ELSE 0
            END
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS column_documentation_pct
FROM system.information_schema.columns
WHERE TABLE_CATALOG <> '__databricks_internal';

-- =========================================================
-- M12C : TABLE TAG COVERAGE
-- =========================================================

WITH tables AS (
    SELECT
        TABLE_CATALOG,
        TABLE_SCHEMA,
        TABLE_NAME
    FROM system.information_schema.tables
    WHERE TABLE_CATALOG <> '__databricks_internal'
),
tagged AS (
    SELECT DISTINCT
        catalog_name,
        schema_name,
        table_name
    FROM system.information_schema.table_tags
)
SELECT
    COUNT(*) AS total_tables,
    SUM(
        CASE WHEN tagged.table_name IS NOT NULL
        THEN 1 ELSE 0 END
    ) AS tagged_tables,
    ROUND(
        100.0 * SUM(
            CASE WHEN tagged.table_name IS NOT NULL
            THEN 1 ELSE 0 END
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS table_tag_coverage_pct
FROM tables
LEFT JOIN tagged
    ON tables.TABLE_CATALOG = tagged.catalog_name
   AND tables.TABLE_SCHEMA = tagged.schema_name
   AND tables.TABLE_NAME = tagged.table_name;

-- =========================================================
-- M12D : TABLE LINEAGE OBSERVATION
-- =========================================================

SELECT
    COUNT(DISTINCT source_table_full_name)
        AS observed_source_tables,
    COUNT(DISTINCT target_table_full_name)
        AS observed_target_tables,
    COUNT(*) AS observed_lineage_events
FROM system.access.table_lineage
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 90);
