-- Approximate map coordinates for the Outdoors trips.
-- Safe to run more than once: it only fills in empty coordinates.
BEGIN;
SET LOCAL lock_timeout = '5s';

UPDATE public.outdoors_episode_locations AS l
SET latitude = c.latitude,
    longitude = c.longitude
FROM (VALUES
    ('Alaska',              64.2,  -152.5),
    ('Colorado',            39.0,  -105.5),
    ('Texas',               31.5,   -99.3),
    ('Utah',                40.8,  -113.8),  -- Bonneville Salt Flats
    ('Wyoming',             43.0,  -107.5),
    ('Bahamas',             24.7,   -77.8),
    ('Texas Hill Country',  30.3,   -98.9),
    ('Devils River, Texas', 29.9,  -101.0),
    ('Florida Everglades',  25.9,   -80.9),
    ('South Texas',         28.0,   -98.5),
    ('Ensenada',            31.87, -116.6)
) AS c(name, latitude, longitude)
WHERE l.name = c.name
  AND l.latitude IS NULL
  AND l.longitude IS NULL;

COMMIT;
