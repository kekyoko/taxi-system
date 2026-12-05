ALTER TABLE rides ADD COLUMN position_tick bigint;
ALTER TABLE rides ADD COLUMN previous_driver_id text REFERENCES drivers(id);
CREATE INDEX rides_active_driver_idx ON rides (driver_id) WHERE status IN ('assigned', 'riding');
CREATE INDEX rides_accept_deadline_idx ON rides (accept_deadline, id) WHERE status = 'assigned';
