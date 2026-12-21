-- core: HubSpot words translated to the product's vocabulary. Views over raw, so
-- a record deleted from raw by reconciliation is gone from every layer at once.

CREATE VIEW core.managers AS
SELECT id AS manager_id, first_name, last_name, email
FROM raw.hubspot_owners;

CREATE VIEW core.people AS
SELECT id AS person_id, firstname AS first_name, lastname AS last_name, email, phone,
       createdate AS created_at, lastmodifieddate AS last_changed_at
FROM raw.hubspot_contacts;

-- A stage HubSpot does not list (pipeline edited since) counts as open: better shown with no
-- label than silently left out of "open deals". Such a deal has no stage_group either: a question
-- about a group does not count it.
CREATE VIEW core.deals AS
SELECT d.id AS deal_id, d.dealname AS name, d.dealstage AS stage, s.label AS stage_label,
       s.is_closed IS NOT TRUE AS is_open, s.stage_group, d.hubspot_owner_id AS manager_id,
       d.createdate AS created_at, d.hs_lastmodifieddate AS last_changed_at
FROM raw.hubspot_deals d
LEFT JOIN raw.hubspot_deal_stages s ON s.pipeline_id = d.pipeline AND s.id = d.dealstage;

-- One row per deal and linked contact. Both sides are joined to what raw holds, so a deal or a
-- contact that reconciliation removed leaves no row, and a link to a contact raw does not hold
-- (yet) is not shown.
CREATE VIEW core.deal_contacts AS
SELECT d.id AS deal_id, c.id AS person_id
FROM raw.hubspot_deal_contacts l
JOIN raw.hubspot_deals d ON d.id = l.deal_id
CROSS JOIN LATERAL jsonb_array_elements_text(l.contact_ids) AS link(contact_id)
JOIN raw.hubspot_contacts c ON c.id = link.contact_id;
