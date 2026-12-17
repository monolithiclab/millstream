-- What finished lately, for a step's live statistics.
CREATE INDEX deliveries_finished ON deliveries (pipeline, finished_at) WHERE finished_at IS NOT NULL;
