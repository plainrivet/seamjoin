-- business: the only layer the MCP role can read. Here, the views over HubSpot's deals alone.

-- Open deals with their last change; the tool applies the threshold (30 days by default)
-- against the data time, not against the clock.
CREATE VIEW business.open_deals AS
SELECT d.deal_id, d.name AS deal_name, d.stage_label, d.manager_id,
       nullif(concat_ws(' ', m.first_name, m.last_name), '') AS manager_name, d.last_changed_at
FROM core.deals d
LEFT JOIN core.managers m ON m.manager_id = d.manager_id
WHERE d.is_open;
