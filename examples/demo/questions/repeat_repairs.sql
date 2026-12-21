-- Clients with at least `times` done repairs in the `days` days before the data time and no
-- HubSpot deal at all (open or closed). Days are days of the session's zone clock.
-- The marker below splits this file: above it, the views the sync builds in `business`; below it,
-- the one SELECT the MCP role runs.

-- The done repairs with their clients (one row per visit, whoever the client may be).
CREATE VIEW business.repeat_repair_visits AS
SELECT v.visit_id, v.starts_at, v.client_name, c.client_id, c.state AS match, c.contacts,
       c.phone_last_four
FROM core.visits v
JOIN core.visit_clients c ON c.visit_id = v.visit_id
WHERE v.type = 'repair' AND v.status = 'done';

-- The contacts that have a deal in any stage, and when each deal was created. A deal deleted or
-- archived in HubSpot is not in the data, and a deal with no contact is not here either.
CREATE VIEW business.repeat_repair_deals AS
SELECT dc.person_id, d.created_at
FROM core.deals d
JOIN core.deal_contacts dc ON dc.deal_id = d.deal_id;

-- The other contacts that have a contact's phone or e-mail: perhaps the same person entered twice.
CREATE VIEW business.repeat_repair_duplicates AS
WITH keys AS (
    SELECT m.person_id, k.key
    FROM core.match_keys m CROSS JOIN LATERAL (VALUES (m.phone_key), (m.email_key)) AS k(key)
    WHERE m.person_id IS NOT NULL AND k.key IS NOT NULL
)
SELECT a.person_id, array_agg(DISTINCT b.person_id ORDER BY b.person_id) AS duplicates
FROM keys a JOIN keys b ON b.key = a.key AND b.person_id <> a.person_id
GROUP BY a.person_id;
-- answer
WITH frequent AS (
    SELECT client_id, match, contacts,
           count(*) AS repairs,
           (array_agg(visit_id ORDER BY starts_at DESC, length(visit_id), visit_id))[1:20] AS visit_ids,
           max(starts_at) AS last_repair_at,
           (array_agg(client_name ORDER BY starts_at DESC, visit_id))[1] AS client_name,
           (array_agg(phone_last_four ORDER BY starts_at DESC, visit_id)
                FILTER (WHERE phone_last_four IS NOT NULL))[1] AS phone_last_four
    FROM business.repeat_repair_visits
    WHERE starts_at <= %(as_of)s  -- a visit after the data time has not happened yet
      AND starts_at::timestamp >= %(as_of)s::timestamp - make_interval(days => %(days)s)
    GROUP BY client_id, match, contacts
    HAVING count(*) >= %(times)s
),
with_deal AS (
    SELECT DISTINCT person_id FROM business.repeat_repair_deals
    WHERE created_at <= %(as_of)s  -- a deal created after the data time has not happened yet
),
checked AS (
    -- the contacts of the client that have a deal: a sure client is listed with none, an
    -- ambiguous one is listed whatever its candidates have
    SELECT f.*, coalesce(h.deal_contacts, ARRAY[]::text[]) AS deal_contacts
    FROM frequent f
    LEFT JOIN (SELECT client_id, array_agg(p ORDER BY p) AS deal_contacts
               FROM frequent CROSS JOIN LATERAL unnest(contacts) AS p
               JOIN with_deal ON person_id = p
               GROUP BY client_id) h USING (client_id)
),
listed AS (
    SELECT * FROM checked WHERE match = 'ambiguous' OR cardinality(deal_contacts) = 0
)
SELECT client_name, phone_last_four, match,
       CASE WHEN match = 'ambiguous' THEN contacts ELSE ARRAY[]::text[] END AS candidate_contact_ids,
       CASE WHEN match = 'ambiguous' THEN deal_contacts ELSE ARRAY[]::text[] END
           AS candidates_with_deal,
       CASE WHEN match = 'unambiguous' THEN coalesce(d.duplicates, ARRAY[]::text[])
            ELSE ARRAY[]::text[] END AS duplicate_contact_ids,
       repairs::int AS repairs, visit_ids AS repair_visit_ids, last_repair_at,
       (count(*) FILTER (WHERE match <> 'ambiguous') OVER ())::int AS total,
       (count(*) FILTER (WHERE match = 'ambiguous') OVER ())::int AS ambiguous_total
FROM listed LEFT JOIN business.repeat_repair_duplicates d ON d.person_id = contacts[1]
ORDER BY match = 'ambiguous', repairs DESC, last_repair_at DESC, client_id
LIMIT 100
