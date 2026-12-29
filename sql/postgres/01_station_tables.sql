-- Table 1: the latest details of every station (only one row per station)
CREATE TABLE IF NOT EXISTS stations (
    station_id   TEXT PRIMARY KEY,
    short_name   TEXT,
    name         TEXT NOT NULL,
    capacity     INTEGER,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    region_id    TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Table 2: a diary of every change. Rows are only added, never edited.
CREATE TABLE IF NOT EXISTS station_changes (
    change_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    operation    TEXT NOT NULL,          -- INSERT, UPDATE or DELETE
    changed_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    station_id   TEXT NOT NULL,
    short_name   TEXT,
    name         TEXT,
    capacity     INTEGER,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    region_id    TEXT
);

-- This function writes one line in the diary
CREATE OR REPLACE FUNCTION log_station_change() RETURNS TRIGGER AS $$
DECLARE
    r stations%ROWTYPE;
BEGIN
    -- A deleted row has only OLD values. Other changes have NEW values.
    IF TG_OP = 'DELETE' THEN
        r := OLD;
    ELSE
        r := NEW;
    END IF;

    INSERT INTO station_changes
        (operation, station_id, short_name, name, capacity, lat, lon, region_id)
    VALUES
        (TG_OP, r.station_id, r.short_name, r.name, r.capacity, r.lat, r.lon, r.region_id);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

-- The trigger runs the function by itself after every change in stations
CREATE OR REPLACE TRIGGER trg_station_changes
AFTER INSERT OR UPDATE OR DELETE ON stations
FOR EACH ROW EXECUTE FUNCTION log_station_change();
