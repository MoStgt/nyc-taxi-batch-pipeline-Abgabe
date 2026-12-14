CREATE SCHEMA features;

CREATE TABLE features.zone_hour (
    zone_id INT,
    pickup_hour TIMESTAMP,
    year INT NOT NULL,
    month INT NOT NULL,
    trip_count BIGINT NOT NULL,
    avg_distance DOUBLE PRECISION,
    avg_fare DOUBLE PRECISION,
    avg_dauer_min DOUBLE PRECISION,
    wochentag smallint NOT NULL,
    stunde smallint NOT NULL,
    PRIMARY KEY (zone_id, pickup_hour)
);