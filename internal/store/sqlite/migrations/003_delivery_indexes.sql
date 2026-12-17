-- A step's deliveries by state, in creation order (an index ends with the rowid): the lease reads the oldest pending ones
-- and stops, whatever the backlog.
CREATE INDEX deliveries_queue ON deliveries (pipeline, step, state);
-- What finished lately, for a step's live statistics.
CREATE INDEX deliveries_finished ON deliveries (pipeline, finished_at) WHERE finished_at IS NOT NULL;
