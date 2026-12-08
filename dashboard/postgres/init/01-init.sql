-- Runs ONCE, the first time the PostgreSQL container starts with an empty volume.
-- Passwords are read from environment variables (\getenv), so no secret is written in Git.

\getenv airflow_pw  AIRFLOW_DB_PASSWORD
\getenv gold_pw     GOLD_DB_PASSWORD
\getenv grafana_pw  GRAFANA_DB_PASSWORD

-- 1. Users (roles)
CREATE ROLE airflow        LOGIN PASSWORD :'airflow_pw';
CREATE ROLE gold_writer    LOGIN PASSWORD :'gold_pw';
CREATE ROLE grafana_reader LOGIN PASSWORD :'grafana_pw';

-- 2. Databases, each owned by the user that writes into it
CREATE DATABASE airflow   OWNER airflow;
CREATE DATABASE cicd_gold OWNER gold_writer;

-- Nobody else may connect by default
REVOKE ALL ON DATABASE airflow   FROM PUBLIC;
REVOKE ALL ON DATABASE cicd_gold FROM PUBLIC;

-- 3. Grafana: read-only access to cicd_gold
GRANT CONNECT ON DATABASE cicd_gold TO grafana_reader;

\connect cicd_gold
GRANT USAGE ON SCHEMA public TO grafana_reader;
-- Every table that gold_writer creates LATER is automatically readable by Grafana
ALTER DEFAULT PRIVILEGES FOR ROLE gold_writer IN SCHEMA public
    GRANT SELECT ON TABLES TO grafana_reader;