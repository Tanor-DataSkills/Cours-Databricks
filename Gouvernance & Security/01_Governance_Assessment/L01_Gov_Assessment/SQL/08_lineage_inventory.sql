
-- =========================================================
-- M09A : TABLE LINEAGE
-- =========================================================

SELECT
    event_time,
    source_table_full_name,
    target_table_full_name,
    entity_type,
    entity_id,
    entity_run_id,
    created_by,
    workspace_id
FROM system.access.table_lineage
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 90)
ORDER BY event_time DESC;

-- =========================================================
-- M09B : COLUMN LINEAGE
-- =========================================================

SELECT
    event_time,
    source_table_full_name,
    source_column_name,
    target_table_full_name,
    target_column_name,
    entity_type,
    entity_id,
    created_by,
    workspace_id
FROM system.access.column_lineage
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 90)
ORDER BY event_time DESC;

-- =========================================================
-- M09C : LINEAGE COVERAGE
-- =========================================================

SELECT
    COUNT(*) AS lineage_events,
    COUNT(DISTINCT source_table_full_name)
        AS distinct_source_tables,
    COUNT(DISTINCT target_table_full_name)
        AS distinct_target_tables,
    COUNT(DISTINCT entity_id)
        AS distinct_entities
FROM system.access.table_lineage
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 90);
