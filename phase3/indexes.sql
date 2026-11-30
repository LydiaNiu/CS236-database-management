-- Phase 3 indexes: speed up the WebUI's filters and "newest first" paging.
-- Safe to run more than once. Run after the Phase 2 data load.

-- unified (1.6M rows)
-- Replace the first version's single-column filter indexes (a filter value that exists
-- only in older LA rows made PostgreSQL scan past all 800,000 newer NYC rows first)
DROP INDEX IF EXISTS idx_unified_zip;
DROP INDEX IF EXISTS idx_unified_status;
DROP INDEX IF EXISTS idx_unified_agency;
DROP INDEX IF EXISTS idx_unified_request_type;
DROP INDEX IF EXISTS idx_unified_channel;

-- Newest-first paging; uid breaks ties so pages never repeat or skip rows
CREATE INDEX IF NOT EXISTS idx_unified_created      ON unified (created DESC, uid);
-- Newest-first paging inside one city (source = 'NYC' or 'LA')
CREATE INDEX IF NOT EXISTS idx_unified_source_created ON unified (source, created DESC, uid);
-- One index per filter column, already sorted newest first within each value
CREATE INDEX IF NOT EXISTS idx_unified_zip_created     ON unified (zip, created DESC, uid);
CREATE INDEX IF NOT EXISTS idx_unified_status_created  ON unified (status, created DESC, uid);
CREATE INDEX IF NOT EXISTS idx_unified_agency_created  ON unified (agency, created DESC, uid);
CREATE INDEX IF NOT EXISTS idx_unified_type_created    ON unified (request_type, created DESC, uid);
CREATE INDEX IF NOT EXISTS idx_unified_channel_created ON unified (channel, created DESC, uid);
CREATE INDEX IF NOT EXISTS idx_unified_type_orig_created ON unified (request_type_original, created DESC, uid);

-- nyc
CREATE INDEX IF NOT EXISTS idx_nyc_created   ON nyc (created_date DESC, unique_key);
CREATE INDEX IF NOT EXISTS idx_nyc_zip       ON nyc (incident_zip);
CREATE INDEX IF NOT EXISTS idx_nyc_status    ON nyc (cleaned_status);
CREATE INDEX IF NOT EXISTS idx_nyc_agency    ON nyc (agency);
CREATE INDEX IF NOT EXISTS idx_nyc_type      ON nyc (complaint_type);
CREATE INDEX IF NOT EXISTS idx_nyc_channel   ON nyc (open_data_channel_type);

-- la
CREATE INDEX IF NOT EXISTS idx_la_created    ON la (createddate DESC, srnumber);
CREATE INDEX IF NOT EXISTS idx_la_zip        ON la (zipcode);
CREATE INDEX IF NOT EXISTS idx_la_status     ON la (cleaned_status);
CREATE INDEX IF NOT EXISTS idx_la_agency     ON la (owner);
CREATE INDEX IF NOT EXISTS idx_la_type       ON la (requesttype);
CREATE INDEX IF NOT EXISTS idx_la_channel    ON la (requestsource);

-- Refresh the planner's statistics so it chooses the new indexes
ANALYZE unified;
ANALYZE nyc;
ANALYZE la;