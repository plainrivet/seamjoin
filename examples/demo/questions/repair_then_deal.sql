-- Clients whose first done visit was a repair and whose first deal was created after it, in one
-- quarter of the business time zone's calendar, counted per manager of that deal.
-- The marker below splits this file: above it, the views the sync builds in `business`; below it,
-- the one SELECT the MCP role runs.

-- The done visits with their clients (one row per visit, whoever the client may be).
CREATE VIEW business.repair_first_visits AS
SELECT v.visit_id, v.starts_at, v.type, v.client_name, c.client_id, c.state AS match, c.contacts,
       c.phone_last_four
FROM core.visits v
JOIN core.visit_clients c ON c.visit_id = v.visit_id
WHERE v.status = 'done';

-- The deals of each contact, in any stage (a deal deleted or archived in HubSpot is not in the
-- data, and a deal with no contact is not here), with the manager that owns it.
CREATE VIEW business.repair_first_deals AS
SELECT dc.person_id, d.deal_id, d.name AS deal_name, d.created_at, d.manager_id,
       nullif(concat_ws(' ', m.first_name, m.last_name), '') AS manager_name
FROM core.deals d
JOIN core.deal_contacts dc ON dc.deal_id = d.deal_id
LEFT JOIN core.managers m ON m.manager_id = d.manager_id;
-- answer
WITH quarter AS (
    -- the quarter `quarters_ago` quarters before the data time's, on the session zone's wall clock
    SELECT date_trunc('quarter', %(as_of)s::timestamp) - make_interval(months => 3 * %(quarters_ago)s)
           AS starts
),
visits AS (
    SELECT * FROM business.repair_first_visits
    WHERE starts_at <= %(as_of)s  -- a visit after the data time has not happened yet
),
firsts AS (
    SELECT client_id, match, contacts,
           min(starts_at) FILTER (WHERE type = 'repair') AS first_repair,
           min(starts_at) FILTER (WHERE type <> 'repair') AS first_other,
           (array_agg(client_name ORDER BY starts_at DESC, visit_id))[1] AS client_name,
           (array_agg(phone_last_four ORDER BY starts_at DESC, visit_id)
                FILTER (WHERE phone_last_four IS NOT NULL))[1] AS phone_last_four
    FROM visits
    GROUP BY client_id, match, contacts
),
repair_first AS (
    -- The first done visit is a repair; if a visit of another type started at the same moment,
    -- which came first is not known, so the client is not counted.
    SELECT * FROM firsts
    WHERE first_repair IS NOT NULL AND (first_other IS NULL OR first_repair < first_other)
),
shared AS (
    -- the earliest done visit of the visits that may be a contact's, with others
    SELECT p.person_id, min(v.starts_at) AS earliest
    FROM visits v CROSS JOIN LATERAL unnest(v.contacts) AS p(person_id)
    WHERE v.match = 'ambiguous'
    GROUP BY p.person_id
),
first_deal AS (
    -- the first deal of each contact
    SELECT DISTINCT ON (person_id) person_id, deal_id, deal_name, created_at, manager_id,
           manager_name
    FROM business.repair_first_deals
    WHERE created_at <= %(as_of)s  -- a deal created after the data time has not happened yet
    ORDER BY person_id, created_at, deal_id
),
fits AS (
    -- a contact whose first deal came after the client's first repair, in the quarter
    SELECT f.*, d.deal_id, d.deal_name, d.created_at AS deal_created_at, d.manager_id,
           d.manager_name, c.person_id
    FROM repair_first f
    CROSS JOIN LATERAL unnest(f.contacts) AS c(person_id)
    JOIN first_deal d ON d.person_id = c.person_id, quarter q
    WHERE d.created_at > f.first_repair
      AND d.created_at::timestamp >= q.starts
      AND d.created_at::timestamp < q.starts + interval '3 months'
),
answer AS (
    -- A deal with several contacts is one row, by deal id, whichever clients they are: the client
    -- with the earliest first repair stands for it. An ambiguous client is a row of its own with
    -- no deal named, when at least one of its candidates fits: which one it is, and so whose
    -- deal, is not known.
    SELECT deal_id, deal_name, manager_id, manager_name, client_name, phone_last_four, match,
           contacts, first_repair, deal_created_at, person_id, client_id
    FROM (
        SELECT DISTINCT ON (deal_id) * FROM fits WHERE match = 'unambiguous'
        ORDER BY deal_id, first_repair, client_id
    ) one
    UNION ALL
    SELECT NULL, NULL, NULL, NULL, client_name, phone_last_four, match, contacts, first_repair,
           NULL, NULL, client_id
    FROM (SELECT DISTINCT ON (client_id) * FROM fits WHERE match = 'ambiguous' ORDER BY client_id) a
)
SELECT deal_id, deal_name, manager_id, manager_name, client_name, phone_last_four, match,
       CASE WHEN match = 'ambiguous' THEN contacts ELSE ARRAY[]::text[] END AS candidate_contact_ids,
       first_repair AS first_repair_at, deal_created_at,
       CASE WHEN s.earliest < first_repair THEN s.earliest END AS possible_earlier_visit_at,
       (count(*) FILTER (WHERE match = 'unambiguous') OVER ())::int AS total,
       (count(*) FILTER (WHERE match = 'ambiguous') OVER ())::int AS ambiguous_total
FROM answer LEFT JOIN shared s ON s.person_id = answer.person_id
ORDER BY match = 'ambiguous', deal_created_at, deal_id, first_repair, client_id
LIMIT 100
