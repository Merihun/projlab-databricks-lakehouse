CREATE SCHEMA IF NOT EXISTS fernhill.bronze COMMENT 'Raw data as received';
CREATE SCHEMA IF NOT EXISTS fernhill.silver COMMENT 'Cleaned data as processed';
CREATE SCHEMA IF NOT EXISTS fernhill.gold   COMMENT 'Curated data for consumption';

CREATE VOLUME IF NOT EXISTS fernhill.bronze.landing;
GRANT USE CATALOG ON CATALOG fernhill TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA fernhill.gold TO `analysts`;