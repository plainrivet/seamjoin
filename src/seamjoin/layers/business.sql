-- business: the only layer the MCP role can read. One view per question plus freshness.

-- Open deals with their last change; the tool applies the threshold (30 days by default)
-- against freshness.as_of, not against the clock.
CREATE VIEW business.open_deals AS
SELECT d.deal_id, d.name AS deal_name, d.stage_label, d.manager_id,
       nullif(concat_ws(' ', m.first_name, m.last_name), '') AS manager_name, d.last_changed_at
FROM core.deals d
LEFT JOIN core.managers m ON m.manager_id = d.manager_id
WHERE d.is_open;

-- The latest finished reconciliation per object, ok or not: data as of, and whether it found a
-- loss. A sync that fails before reconciling writes no row: the previous one stays, while raw may
-- already hold newer rows than its as_of.
CREATE VIEW business.freshness AS
SELECT DISTINCT ON (source, object) source, object, as_of, finished_at, ok, lost
FROM meta.sync_runs
ORDER BY source, object, id DESC;
