-- Create schemas
create schema if not exists raw;
create schema if not exists analytics;
create schema if not exists sandbox;
create schema if not exists ops;
-- Create a pipeline service role
create role lakehouse_pipeline
login
password 'local password required'
nosuperuser
nocreatedb
nocreaterole;
-- Grant access:
GRANT CONNECT ON DATABASE local_lakehouse to lakehouse_pipeline;

GRANT USAGE ON SCHEMA raw, analytics, ops TO lakehouse_pipeline;
GRANT CREATE ON SCHEMA raw, analytics, ops TO lakehouse_pipeline;
-- Set default privileges (so new tables are writable):
ALTER DEFAULT PRIVILEGES IN SCHEMA raw
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO lakehouse_pipeline;

ALTER DEFAULT PRIVILEGES IN SCHEMA analytics
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO lakehouse_pipeline;

ALTER DEFAULT PRIVILEGES IN SCHEMA ops
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO lakehouse_pipeline;

-- Create pipeline metadata tables

create table ops.pipeline_runs(
	run_id	UUID	primary key,
	pipeline_name	text not null,
	run_type	text not null,
	status	text not null,
	started_at	timestamp not null,
	finished_at timestamp,
	row_count	bigint,
	error_message	text
);

CREATE TABLE ops.data_quality_results (
    run_id        UUID,
    table_name    TEXT,
    check_name    TEXT,
    status        TEXT,
    failed_rows   BIGINT,
    checked_at    TIMESTAMP DEFAULT now()
);
-- shows current pgsql setup
select current_database(), current_user;

-- creates a raw test table
create table raw.test_access(
	id int
);

-- add data into raw test_access table
insert into raw.test_access values (1);
select * from raw.test_access;

-- cerify roles exist
SELECT rolname, rolcanlogin, rolsuper
FROM pg_roles
WHERE rolname = 'lakehouse_pipeline';

--create orders table to ingest data from IDE pyspark medallion architecture
create table if not exists analytics.fact_orders (
	order_id TEXT PRIMARY KEY,
    customer_id TEXT,
    order_date DATE,
    status TEXT,
    total_amount NUMERIC(12,2),
    currency TEXT,
    ingest_date DATE
);
)