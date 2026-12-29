-- PRACTICE ONLY: these are made-up changes, so we can test CDC and SCD Type 2.
-- Each statement picks a Jersey City station by its short name.

-- 1. A station gets 5 more docks
UPDATE stations
SET capacity = capacity + 5, updated_at = clock_timestamp()
WHERE station_id = (SELECT station_id FROM stations
                    WHERE short_name LIKE 'JC%' ORDER BY short_name LIMIT 1);

-- 2. A station gets a new name
UPDATE stations
SET name = name || ' (New)', updated_at = clock_timestamp()
WHERE station_id = (SELECT station_id FROM stations
                    WHERE short_name LIKE 'JC%' ORDER BY short_name LIMIT 1 OFFSET 1);

-- 3. A station is closed
DELETE FROM stations
WHERE station_id = (SELECT station_id FROM stations
                    WHERE short_name LIKE 'JC%' ORDER BY short_name LIMIT 1 OFFSET 2);

-- See the diary
SELECT change_id, operation, short_name, name, capacity, changed_at
FROM station_changes
ORDER BY change_id DESC
LIMIT 3;
