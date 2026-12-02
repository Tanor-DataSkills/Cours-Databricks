
-- =========================================================
-- M11A : AUDIT EVENTS
-- =========================================================

SELECT
    event_date,
    event_time,
    workspace_id,
    user_identity.email AS user_email,
    service_name,
    action_name,
    request_id,
    response.statusCode AS status_code,
    source_ip_address
FROM system.access.audit
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 30)
ORDER BY event_time DESC
LIMIT 1000;

-- =========================================================
-- M11B : UNITY CATALOG EVENTS
-- =========================================================

SELECT
    service_name,
    action_name,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_identity.email) AS distinct_users,
    MAX(event_time) AS last_event
FROM system.access.audit
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 30)
  AND service_name = 'unityCatalog'
GROUP BY
    service_name,
    action_name
ORDER BY event_count DESC;

-- =========================================================
-- M11C : PERMISSION-RELATED ACTIVITY
-- Exploratory extraction; validate action names
-- =========================================================

SELECT
    event_time,
    user_identity.email AS actor,
    service_name,
    action_name,
    request_params,
    response.statusCode AS status_code
FROM system.access.audit
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 30)
  AND (
      LOWER(action_name) LIKE '%permission%'
      OR LOWER(action_name) LIKE '%grant%'
      OR LOWER(action_name) LIKE '%revoke%'
  )
ORDER BY event_time DESC;

-- =========================================================
-- M11D : AUDIT COVERAGE
-- =========================================================

SELECT
    MIN(event_time) AS first_available_event,
    MAX(event_time) AS latest_available_event,
    COUNT(*) AS total_events,
    COUNT(DISTINCT workspace_id) AS workspace_count
FROM system.access.audit
WHERE event_date >= DATE_SUB(CURRENT_DATE(), 30);
