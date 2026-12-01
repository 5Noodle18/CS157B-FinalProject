-- btree_gist lets a GiST exclusion constraint combine equality on
-- (airport_id, operation_type) with range overlap on the slot interval.
-- Used by AIRPORT_SLOT in the schema.
CREATE EXTENSION IF NOT EXISTS btree_gist;
