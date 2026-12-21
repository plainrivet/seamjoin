-- core: which contact is which visit's client. Reads core.people (person_id, phone, email) and
-- core.visits (visit_id, phone, email), so it is built only for a deployment that configures both
-- HubSpot and Postgres; the rules are in core.match_keys below, written once for both sides.

-- The keys of a person: the phone in international form and the e-mail; never a name. A visit is
-- looked up by its phone, or by its e-mail when it has no phone; a contact is found by either.
--
-- Both texts first lose what a copied text carries unseen: other spaces become a plain space,
-- two other dashes a plain one, zero-width and direction marks go (the ones in the list below).
--
-- Phone: trimmed text of a leading `+` (only there, or as `(+`) and digits, with spaces, round
-- brackets, dashes and dots anywhere, and `/` between digits when five or more follow the last one
-- (030/1234567; not 030 1234567/8, two numbers in one). How people write a number of their own
-- country is the deployment's setting ([phones] in seamjoin.toml, here the view core.phone_rules):
-- the country code, the trunk prefix a national number starts with (may be empty) and how many
-- digits a national number has without it (one or more lengths). After the separators are dropped,
-- the digits are read as the first of these that fits:
--   +<country code and number>       any country
--   00<country code and number>      any country; the digit after 00 is not 0
--   <trunk prefix><national number>  the country of the setting
--   <its country code and number>    as written without `+`
-- An international number has 8 to 15 digits. One of the setting's country must have a national
-- number of an allowed length after the country code; a trunk prefix written between the two, as
-- in +44 (0)20 7946 0958, is dropped. In a number of another country after `+` or 00 only `(0)`,
-- in brackets, is dropped there: nothing else shows that a 0 is a trunk prefix. Not after 39:
-- Italy's numbers keep their 0, so +39 (0)6 is +39 06.
-- Where two readings fit one text:
--   * 00 and a digit other than 0 is international, though 0 and a national number may be as long
--     (0043 1 234567 in Germany): national numbers do not start with 0 after a trunk 0;
--   * with no trunk prefix, a text of a national length is national, though it may start with the
--     digits of the country code (391 234 5678 in Italy): a number without `+` is more likely
--     national (an assumption, not measured);
--   * after the country code, the trunk prefix is dropped when what is left still has an allowed
--     length (+49 (0)30 1234567, where both 9 and 10 digits are allowed); else it is a part of the
--     number (+7 812 1234567 in Russia, whose trunk prefix is 8).
-- Digits in brackets at the very end, when the text without them is a phone too, are an extension
-- or a second ending: no key (030 1234567 (12) in Germany). 067 123 45 (67) in Ukraine is one
-- number: without its brackets it is too short.
-- Anything else is not a phone and gives no key from the phone: letters (an extension such as
-- `ext 12`), another symbol, a `+` inside, too few or too many digits, a national number without
-- the country's trunk prefix; also one digit repeated (0000000000), typed for "no phone".
-- A visit's phone that gives a key wins: its e-mail is used only when the phone gives none, not
-- when no contact has that phone.
--
-- E-mail: trimmed, lower case (by the database's locale), one `@` with text on both sides and no
-- space; anything else ("none", "n/a") gives no key, because such texts would join every visit
-- that has them.
--
-- Where this joins two people or misses one:
--   * people who share a phone or an e-mail (a family, an office) are one client when at most one
--     of them is a contact: names are not compared;
--   * a placeholder that looks real (no@email.com, +1234567890) is a key like any other: a
--     deployment whose staff type one turns it into NULL in its translate/*.sql;
--   * a number of another country in its national form, or in the international one without `+` or
--     00, may be read as one of the setting's country: a deployment has one country. In the United
--     States 47 22 12 34 56, a number of Norway, is +1 472 212 3456. Else it gives no key;
--   * an extension written as plain digits (030 1234567 12, 030 1234567-12) is read as a part of
--     the number where the country, or another country's number after `+`, may be that long; so
--     are two numbers joined by `/` whose digits together fit one;
--   * not read, so no key or a wrong one: an international prefix other than 00 (011 in the United
--     States, 0011 in Australia, 010 in Japan), a carrier code (Brazil), digits a mobile number
--     has in one form only (Argentina's 9 and 15), a local number without its area code. Italy
--     keeps its 0 after +39: its trunk prefix is empty, and +39 6 for +39 06 is not repaired;
--   * visits of one person, some with the phone and some with only the e-mail, are one client
--     only through a contact that has both; without one they are two.
CREATE VIEW core.match_keys AS
SELECT s.person_id, s.visit_id,
       CASE WHEN n.number !~ ('^(' || r.country_code || ')?([0-9])\2*$')
            THEN 'phone:+' || n.number END AS phone_key,
       'email:' || e.address AS email_key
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
CROSS JOIN (  -- whole: the digits of an international number, of the setting's country or another
    SELECT *, '^(' || country_code || national || '|(?!' || country_code || ')[1-9][0-9]{7,14})$'
           AS whole
    FROM core.phone_rules
) r
LEFT JOIN LATERAL (
    SELECT t.text, regexp_replace(t.text, '[^0-9]', '', 'g') AS digits,
           length(regexp_replace(  -- how many digits are in brackets at the end
               substring(t.text FROM '\([^()]*\)?[[:space:].-]*$'), '[^0-9]', '', 'g')) AS tail
    FROM (SELECT regexp_replace(  -- `(0)` after another country's code
                     regexp_replace(s.phone, '^[[:space:]]+|[[:space:]]+$', '', 'g'),
                     '^(\(?(\+|00)[[:space:]().-]*(?!39|' || r.country_code
                     || ')[1-9][0-9]{0,2}[[:space:]).-]*)\([[:space:]]*0[[:space:]]*\)',
                     '\1') AS text) t
    WHERE t.text ~ '^(\(?\+)?[0-9[:space:]().-]+(/[0-9[:space:]().-]+)*$'
      AND t.text !~ '/([^0-9/]*[0-9]){0,4}[^0-9/]*$'
) p ON true
LEFT JOIN LATERAL (  -- the first reading that fits, its length not checked yet
    SELECT CASE
        WHEN p.text ~ '^\(?\+' THEN p.digits
        WHEN p.digits ~ '^00[1-9]' THEN substr(p.digits, 3)
        WHEN p.digits ~ ('^' || r.trunk_prefix || r.national || '$')
            THEN r.country_code || substr(p.digits, length(r.trunk_prefix) + 1)
        WHEN p.digits ~ ('^' || r.country_code) THEN p.digits
    END AS digits
) i ON true
LEFT JOIN LATERAL (  -- a trunk prefix after the code goes; then the lengths are checked: with the
    SELECT t.digits AS number  -- digits in brackets at the end it is whole, without them it is not
    FROM (SELECT regexp_replace(i.digits, '^(' || r.country_code || ')' || r.trunk_prefix
                                          || r.national || '$', '\1\2') AS digits) t
    WHERE t.digits ~ r.whole AND left(t.digits, -coalesce(p.tail, 0)) !~ r.whole
) n ON true
CROSS JOIN LATERAL (
    SELECT CASE WHEN a.address ~ '^[^@[:space:]]+@[^@[:space:]]+$' THEN a.address END AS address
    FROM (SELECT lower(regexp_replace(s.email, '^[[:space:]]+|[[:space:]]+$', '', 'g')) AS address) a
) e;

-- One row per visit and candidate contact, and one row for a visit with no candidate.
--   visit_id    as text, whatever type the source has.
--   client_id   the client: the lowest id of its visits, shorter ids first so that numbers keep
--               their order. Its visits are those of one unambiguous contact, else those with the
--               same key; a visit with no key is a client of its own. It changes when that visit
--               is deleted.
--   person_id   the contact (core.people), NULL for state `none`.
--   phone_last_four  of the visit's phone when it is one by the rules above, else NULL.
--   state       unambiguous: exactly one contact has the key, for any number of visits;
--               ambiguous: two or more do, one row per candidate, none chosen;
--               none: the visit has no key, or no contact has it.
CREATE VIEW core.person_links AS
WITH contacts AS (
    SELECT person_id, key, count(*) OVER (PARTITION BY key) AS candidates
    FROM (SELECT person_id, phone_key AS key FROM core.match_keys
          UNION ALL
          SELECT person_id, email_key FROM core.match_keys) k
    WHERE person_id IS NOT NULL AND key IS NOT NULL
),
links AS (
    SELECT v.visit_id, v.key, right(v.phone_key, 4) AS phone_last_four, c.person_id,
           CASE WHEN c.person_id IS NULL THEN 'none'
                WHEN c.candidates = 1 THEN 'unambiguous'
                ELSE 'ambiguous' END AS state
    FROM (SELECT visit_id, phone_key, coalesce(phone_key, email_key) AS key
          FROM core.match_keys WHERE visit_id IS NOT NULL) v
    LEFT JOIN contacts c ON c.key = v.key
)
SELECT visit_id,
       first_value(visit_id) OVER (
           PARTITION BY CASE WHEN state = 'unambiguous' THEN 'contact:' || person_id
                             ELSE coalesce(key, 'visit:' || visit_id) END
           ORDER BY length(visit_id), visit_id) AS client_id,
       person_id, state, phone_last_four
FROM links;

-- One row per visit, so that a count of visits or clients does not count an ambiguous one once per
-- candidate. The visits of one client all have the same state and the same contacts.
--   contacts  the contacts (core.people) the client is or may be: one, the candidates, or none.
CREATE VIEW core.visit_clients AS
SELECT visit_id, client_id, state, phone_last_four,
       coalesce(array_agg(person_id ORDER BY person_id) FILTER (WHERE person_id IS NOT NULL),
                ARRAY[]::text[]) AS contacts
FROM core.person_links
GROUP BY visit_id, client_id, state, phone_last_four;
