-- core: which contact is which visit's client. Reads core.people (person_id, phone, email) and
-- core.visits (visit_id, phone, email), so it is built only for a deployment that configures both
-- HubSpot and Postgres; the rules are in core.match_keys below, written once for both sides.

-- The key of a person: the phone in international form, else the e-mail; never a name.
--
-- Both texts first lose what a copied text carries unseen: other spaces become a plain space,
-- two other dashes a plain one, zero-width and direction marks go (the ones in the list below).
--
-- Phone: trimmed text of a leading `+` (only there) and digits, with spaces, round brackets,
-- dashes and dots anywhere. After the separators are dropped, the digits are read as
--   +<country code and number>      8 to 15 digits, first not 0
--   0 and nine digits                Ukrainian national form: +380 and the nine
--   380 and nine digits              as written without `+`
--   00<country code and number>      the `00` prefix, 8 to 15 digits after it
-- A number starting 380 (with or without `+` or `00`) must have exactly nine digits after it.
-- `0` and nine digits wins over a `00`-prefixed number of eight digits (both are ten digits).
-- Anything else is not a phone and gives no key from the phone: letters (an extension such as
-- `ext 12`), another symbol, a `+` inside, too few or too many digits, nine digits with no
-- prefix; also one digit repeated (0000000000), which people type for "no phone".
-- A phone that gives a key wins: an e-mail is read only when the phone gives none, also when no
-- contact has that phone.
--
-- E-mail: trimmed, lower case (by the database's locale), one `@` with text on both sides and no
-- space; anything else ("none", "n/a") gives no key, because such texts would join every visit
-- that has them.
--
-- Where this joins two people or misses one:
--   * people who share a phone or an e-mail (a family, an office) are one client: names are not
--     compared;
--   * a placeholder that looks real (no@email.com, +1234567890) is a key like any other: a
--     deployment whose staff type one turns it into NULL in its translate/*.sql;
--   * a foreign number in its national form with 0 and nine digits (0612345678) is read as
--     Ukrainian;
--   * a visit with only the e-mail of a contact that has a phone finds no contact, and is a
--     client apart from the visits with that phone.
CREATE VIEW core.match_keys AS
SELECT s.person_id, s.visit_id,
       coalesce(CASE WHEN n.number !~ '^(380)?([0-9])\2*$' THEN 'phone:+' || n.number END,
                'email:' || e.address) AS key
FROM (SELECT o.person_id, o.visit_id,
             translate(o.phone, c.unseen, c.plain) AS phone,
             translate(o.email, c.unseen, c.plain) AS email
      FROM (SELECT person_id, NULL AS visit_id, phone, email FROM core.people
            UNION ALL
            SELECT NULL, visit_id::text, phone, email FROM core.visits) o
      -- six spaces and two dashes have a plain counterpart; the rest are removed
      CROSS JOIN (VALUES (U&'\00A0\2003\2007\2009\202F\3000\2011\2013'
                          '\200B\200E\200F\202A\202C\202D\2060\FEFF', '      --'))
                 AS c (unseen, plain)) s
LEFT JOIN LATERAL (
    SELECT t.text, regexp_replace(t.text, '[^0-9]', '', 'g') AS digits
    FROM (SELECT regexp_replace(s.phone, '^[[:space:]]+|[[:space:]]+$', '', 'g') AS text) t
    WHERE t.text ~ '^\+?[0-9[:space:]().-]+$'
) p ON true
LEFT JOIN LATERAL (
    SELECT CASE
        WHEN left(p.text, 1) = '+' THEN
            CASE WHEN p.digits ~ '^[1-9][0-9]{7,14}$'
                  AND (p.digits !~ '^380' OR p.digits ~ '^380[0-9]{9}$') THEN p.digits END
        WHEN p.digits ~ '^0[0-9]{9}$' THEN '380' || substr(p.digits, 2)
        WHEN p.digits ~ '^380[0-9]{9}$' THEN p.digits
        WHEN p.digits ~ '^00[1-9][0-9]{7,14}$'
             AND (substr(p.digits, 3) !~ '^380' OR substr(p.digits, 3) ~ '^380[0-9]{9}$')
            THEN substr(p.digits, 3)
    END AS number
) n ON true
CROSS JOIN LATERAL (
    SELECT CASE WHEN a.address ~ '^[^@[:space:]]+@[^@[:space:]]+$' THEN a.address END AS address
    FROM (SELECT lower(regexp_replace(s.email, '^[[:space:]]+|[[:space:]]+$', '', 'g')) AS address) a
) e;

-- One row per visit and candidate contact, and one row for a visit with no candidate.
--   visit_id    as text, whatever type the source has.
--   client_id   the client: the lowest id of the visits that have the same key, shorter ids first
--               so that numbers keep their order (a visit with no key is a client of its own: its
--               own id). A client is found by this, with or without a contact. It changes when
--               that visit is deleted.
--   person_id   the contact (core.people), NULL for state `none`.
--   state       unambiguous: exactly one contact has the key, for any number of visits;
--               ambiguous: two or more do, one row per candidate, none chosen;
--               none: the visit has no key, or no contact has it.
CREATE VIEW core.person_links AS
WITH contacts AS (
    SELECT person_id, key, count(*) OVER (PARTITION BY key) AS candidates
    FROM core.match_keys
    WHERE person_id IS NOT NULL
),
visits AS (
    SELECT visit_id, key,
           CASE WHEN key IS NULL THEN visit_id
                ELSE first_value(visit_id)
                     OVER (PARTITION BY key ORDER BY length(visit_id), visit_id) END AS client_id
    FROM core.match_keys
    WHERE visit_id IS NOT NULL
)
SELECT v.visit_id, v.client_id, c.person_id,
       CASE WHEN c.person_id IS NULL THEN 'none'
            WHEN c.candidates = 1 THEN 'unambiguous'
            ELSE 'ambiguous' END AS state
FROM visits v
LEFT JOIN contacts c ON c.key = v.key;
