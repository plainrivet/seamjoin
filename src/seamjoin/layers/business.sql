-- business: the only layer the MCP role can read. One view per question plus freshness.

-- Open deals with their last change; the tool applies the threshold (30 days by default)
-- against freshness.as_of, not against the clock.
CREATE VIEW business.open_deals AS
SELECT d.deal_id, d.name AS deal_name, d.stage_label, d.manager_id,
       nullif(concat_ws(' ', m.first_name, m.last_name), '') AS manager_name, d.last_changed_at
FROM core.deals d
LEFT JOIN core.managers m ON m.manager_id = d.manager_id
WHERE d.is_open;

-- Per object: the latest sync's outcome, and data as of the latest sync that finished its check
-- (as_of NULL until one has). A sync that failed before its last check (error set) marks the
-- answer not ok: raw may already hold newer rows than as_of, or a part of a load. A failure while
-- reading deal-contact links comes after the checks' ok rows, so as_of is then overstated for
-- the links (the answer is still marked not ok). A sync refused
-- because another was running (object 'sync') changed nothing in raw: left out.
CREATE VIEW business.freshness AS
SELECT DISTINCT ON (r.source, r.object) r.source, r.object,
       (SELECT max(c.as_of) FROM meta.sync_runs c
        WHERE (c.source, c.object) = (r.source, r.object) AND c.error IS NULL) AS as_of,
       r.finished_at, r.ok, r.lost, r.refused_empty_source, r.error
FROM meta.sync_runs r
WHERE r.object <> 'sync'
ORDER BY r.source, r.object, r.id DESC;
