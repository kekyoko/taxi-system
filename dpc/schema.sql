CREATE TABLE IF NOT EXISTS dpc_requests (
  id text PRIMARY KEY, ride_id text UNIQUE NOT NULL, district text NOT NULL, pickup text NOT NULL,
  mode text NOT NULL CHECK(mode IN ('local','ray')), body_hash text NOT NULL,
  idem_key text UNIQUE, status text NOT NULL CHECK(status IN ('queued','processing','done','rejected','failed')),
  result jsonb, received_ns bigint NOT NULL, started_ns bigint, ended_ns bigint, delivered_ns bigint,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dpc_effects (
  ride_id text PRIMARY KEY, request_id text NOT NULL, decision jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dpc_fault_hits (
  id bigserial PRIMARY KEY, name text NOT NULL, ride_id text NOT NULL, created_at timestamptz DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dpc_reports (
  name text PRIMARY KEY, status text NOT NULL, result jsonb, error text, updated_at timestamptz DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dpc_panel_runs (
  run_id text PRIMARY KEY, started_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dpc_panel (
  run_id text NOT NULL, district text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
  samples bigint NOT NULL, speed_sum bigint NOT NULL, PRIMARY KEY(run_id,district,window_start)
);
CREATE TABLE IF NOT EXISTS dpc_generations (
  role text PRIMARY KEY, owner text NOT NULL, generation bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS dpc_history (
  id bigserial PRIMARY KEY, role text NOT NULL, owner text NOT NULL, generation bigint NOT NULL,
  action text NOT NULL, accepted boolean NOT NULL, ride_id text, result jsonb, created_at timestamptz DEFAULT now()
);
-- Separate, explicitly unsafe experiment data. Never use live drivers for a race demonstration.
CREATE TABLE IF NOT EXISTS dpc_race_cars(id integer PRIMARY KEY, free boolean NOT NULL);
CREATE TABLE IF NOT EXISTS dpc_race_assignments(id text PRIMARY KEY, car_id integer NOT NULL);
CREATE TABLE IF NOT EXISTS dpc_task_attempts (
  id bigserial PRIMARY KEY, ride_id text NOT NULL, worker_pid integer NOT NULL,
  created_at timestamptz DEFAULT now()
);
