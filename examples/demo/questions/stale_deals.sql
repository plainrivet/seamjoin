-- Open deals with no change for more than `days` days, as of the data time.
-- The marker below splits this file: above it, views the sync builds in `business` (none here:
-- business.open_deals comes with the product); below it, the one SELECT the MCP role runs.
-- answer
SELECT deal_id, deal_name, stage_label AS stage, manager_id, manager_name, last_changed_at,
       extract(day FROM %(as_of)s - last_changed_at)::int AS days_without_change
FROM business.open_deals
WHERE last_changed_at < %(as_of)s - make_interval(days => %(days)s) OR last_changed_at IS NULL
ORDER BY last_changed_at NULLS FIRST, deal_id
