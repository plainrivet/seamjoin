-- core.visits: the bookings app's words in the product's vocabulary. A visit is a technician's
-- trip to an address. The type is inspection, repair or installation; the status is scheduled,
-- done, missed or cancelled (the app's own values, kept as they are).
CREATE VIEW core.visits AS
SELECT id::text AS visit_id, client_name, phone, email, starts_at, type, status,
       changed_at AS last_changed_at
FROM raw.postgres_visits;
