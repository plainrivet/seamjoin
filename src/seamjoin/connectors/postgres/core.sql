-- core: the translation of a client's tables is the deployment's own (translate/*.sql), so this
-- connector adds no views. One statement, because the layer build refuses an empty one.
SELECT 1;
