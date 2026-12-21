-- Visits that did not happen (missed or cancelled) in one week of the business time zone, and how
-- many of them belong to a client with an open deal, to an ambiguous match or to nobody.
-- The marker below splits this file: above it, the views the sync builds in `business`; below it,
-- the one SELECT the MCP role runs.

-- The visits that did not happen, with the state of their client's match and its contacts.
CREATE VIEW business.missed_visit_clients AS
SELECT v.visit_id, v.starts_at, v.status, c.state AS match, c.contacts
FROM core.visits v
JOIN core.visit_clients c ON c.visit_id = v.visit_id
WHERE v.status IN ('missed', 'cancelled');

-- The contacts that have a deal not yet closed, and when each such deal was created.
CREATE VIEW business.missed_visit_open_deals AS
SELECT dc.person_id, d.created_at
FROM core.deals d
JOIN core.deal_contacts dc ON dc.deal_id = d.deal_id
WHERE d.is_open;
-- answer
WITH week AS (
    -- Monday 00:00 of the week `weeks_ago` weeks before the data time's week, on the wall clock
    -- of the session's zone: a week with a daylight-saving change has 167 or 169 hours
    SELECT date_trunc('week', %(as_of)s::timestamp) - make_interval(weeks => %(weeks_ago)s) AS starts
),
hit AS (
    SELECT m.visit_id, m.starts_at, m.match, m.contacts,
           m.match = 'unambiguous' AND EXISTS (
               SELECT 1 FROM business.missed_visit_open_deals o
               WHERE o.person_id = m.contacts[1] AND o.created_at <= %(as_of)s  -- not yet created: no deal
           ) AS has_open_deal
    FROM business.missed_visit_clients m, week
    WHERE m.starts_at::timestamp >= week.starts
      AND m.starts_at::timestamp < week.starts + interval '7 days'
      -- A visit is missed once its time has come; a cancellation is known before it, so a
      -- cancelled visit later in the week still counts.
      AND (m.status = 'cancelled' OR m.starts_at <= %(as_of)s)
)
SELECT (SELECT starts::timestamptz FROM week) AS week_starts_at,
       (SELECT (starts + interval '7 days')::timestamptz FROM week) AS week_ends_at,
       count(*)::int AS total_visits,
       coalesce((array_agg(visit_id ORDER BY starts_at, length(visit_id), visit_id))[1:20],
                ARRAY[]::text[]) AS total_visit_ids,
       (count(*) FILTER (WHERE has_open_deal))::int AS with_open_deal,
       coalesce((array_agg(visit_id ORDER BY starts_at, length(visit_id), visit_id)
                     FILTER (WHERE has_open_deal))[1:20], ARRAY[]::text[])
           AS with_open_deal_visit_ids,
       (count(*) FILTER (WHERE NOT has_open_deal))::int AS all_other_visits,
       (count(*) FILTER (WHERE match = 'unambiguous' AND NOT has_open_deal))::int AS no_open_deal,
       coalesce((array_agg(visit_id ORDER BY starts_at, length(visit_id), visit_id)
                     FILTER (WHERE match = 'unambiguous' AND NOT has_open_deal))[1:20],
                ARRAY[]::text[]) AS no_open_deal_visit_ids,
       (count(*) FILTER (WHERE match <> 'unambiguous'))::int AS cannot_tell,
       (count(*) FILTER (WHERE match = 'ambiguous'))::int AS ambiguous,
       coalesce((array_agg(visit_id ORDER BY starts_at, length(visit_id), visit_id)
                     FILTER (WHERE match = 'ambiguous'))[1:20], ARRAY[]::text[])
           AS ambiguous_visit_ids,
       coalesce((SELECT (array_agg(DISTINCT p.person_id ORDER BY p.person_id))[1:20]
                 FROM hit h CROSS JOIN LATERAL unnest(h.contacts) AS p(person_id)
                 WHERE h.match = 'ambiguous'), ARRAY[]::text[]) AS ambiguous_candidate_ids,
       (count(*) FILTER (WHERE match = 'none'))::int AS no_contact,
       coalesce((array_agg(visit_id ORDER BY starts_at, length(visit_id), visit_id)
                     FILTER (WHERE match = 'none'))[1:20], ARRAY[]::text[])
           AS no_contact_visit_ids
FROM hit
