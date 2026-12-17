-- An applied proposal's measured effect (spec section 11.3), as JSON; null until the insights projector measured it.
ALTER TABLE proposals ADD COLUMN outcome TEXT NOT NULL DEFAULT 'null';
