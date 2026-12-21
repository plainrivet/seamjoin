-- Open deals after the inspection whose client's last done inspection is more than `days` days
-- old. Days are days of the session's zone clock, as in stale_deals: a deal listed never counts
-- fewer days than `days`.
-- The marker below splits this file: above it, the views the sync builds in `business`; below it,
-- the one SELECT the MCP role runs.

-- A deal in a stage of the group `after_inspection` (seamjoin.toml), once per contact it has.
CREATE VIEW business.stuck_deal_contacts AS
SELECT d.deal_id, d.name AS deal_name, d.stage_label, d.created_at, d.manager_id,
       nullif(concat_ws(' ', m.first_name, m.last_name), '') AS manager_name,
       dc.person_id
FROM core.deals d
JOIN core.deal_contacts dc ON dc.deal_id = d.deal_id
LEFT JOIN core.managers m ON m.manager_id = d.manager_id
WHERE d.is_open AND d.stage_group = 'after_inspection';

-- The visits with their clients (one row per visit, whoever the client may be).
CREATE VIEW business.stuck_deal_visits AS
SELECT v.visit_id, v.starts_at, v.type, v.status, v.client_name, c.state, c.contacts,
       c.phone_last_four
FROM core.visits v
JOIN core.visit_clients c ON c.visit_id = v.visit_id;
-- answer
WITH visits AS (
    SELECT * FROM business.stuck_deal_visits
    WHERE starts_at <= %(as_of)s  -- a visit after the data time has not happened yet
),
clients AS (
    -- the clients that are one HubSpot contact: a visit whose key two contacts share is not theirs
    SELECT contacts[1] AS person_id,
           max(starts_at) FILTER (WHERE type = 'inspection' AND status = 'done') AS last_inspection,
           -- the name and the phone as the client's latest visits wrote them
           (array_agg(client_name ORDER BY starts_at DESC, visit_id))[1] AS client_name,
           (array_agg(phone_last_four ORDER BY starts_at DESC, visit_id)
                FILTER (WHERE phone_last_four IS NOT NULL))[1] AS phone_last_four
    FROM visits
    WHERE state = 'unambiguous'
    GROUP BY contacts[1]
),
shared AS (
    -- the latest done inspection of the visits that may be a contact's, with others
    SELECT p.person_id, max(v.starts_at) AS latest
    FROM visits v CROSS JOIN LATERAL unnest(v.contacts) AS p(person_id)
    WHERE v.state = 'ambiguous' AND v.type = 'inspection' AND v.status = 'done'
    GROUP BY p.person_id
),
deals AS (
    -- A deal with several contacts is one deal: the contact whose client was inspected last
    -- stands for it, so that a recent inspection of any of them keeps the deal off the list.
    SELECT DISTINCT ON (d.deal_id) d.deal_id, d.deal_name, d.stage_label, d.manager_id,
           d.manager_name, c.last_inspection, c.client_name, c.phone_last_four
    FROM business.stuck_deal_contacts d
    JOIN clients c ON c.person_id = d.person_id AND c.last_inspection IS NOT NULL
    WHERE d.created_at <= %(as_of)s  -- a deal created after the data time has not happened yet
    ORDER BY d.deal_id, c.last_inspection DESC, c.person_id
),
possible AS (
    SELECT d.deal_id, max(s.latest) AS latest
    FROM business.stuck_deal_contacts d JOIN shared s ON s.person_id = d.person_id
    GROUP BY d.deal_id
)
SELECT deals.deal_id, deal_name, stage_label AS stage, manager_id, manager_name, client_name,
       phone_last_four, last_inspection AS inspected_at,
       extract(day FROM %(as_of)s::timestamp - last_inspection::timestamp)::int
           AS days_since_inspection,
       CASE WHEN possible.latest > last_inspection THEN possible.latest END
           AS possible_later_inspection_at,
       (count(*) OVER ())::int AS total
FROM deals LEFT JOIN possible ON possible.deal_id = deals.deal_id
WHERE last_inspection::timestamp < %(as_of)s::timestamp - make_interval(days => %(days)s)
ORDER BY last_inspection, deals.deal_id
LIMIT 100
