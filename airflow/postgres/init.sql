-- Runs once on first start. The `airflow` metadata DB is created by POSTGRES_DB;
-- this adds the analytical warehouse next to it.
CREATE DATABASE neows_dw OWNER neows;
