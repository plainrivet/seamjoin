-- Open deals with no change for more than `days` days, as of the data time. Days are days of the
-- business time zone's clock (the session's zone): the threshold and the count are one measure,
-- both on wall-clock timestamps, so a listed deal never counts fewer days than `days`.
-- The marker below splits this file: above it, views the sync builds in `business` (none here:
-- business.open_deals comes with the product); below it, the one SELECT the MCP role runs.
-- answer
SELECT deal_id, deal_name, stage_label AS stage, manager_id, manager_name, last_changed_at,
       extract(day FROM %(as_of)s::timestamp - last_changed_at::timestamp)::int AS days_without_change
FROM business.open_deals
WHERE last_changed_at::timestamp < %(as_of)s::timestamp - make_interval(days => %(days)s)
   OR last_changed_at IS NULL
ORDER BY last_changed_at NULLS FIRST, deal_id
