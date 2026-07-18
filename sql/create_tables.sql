USE nyc_taxi;

CREATE TABLE metrics_by_hour (
	year SMALLINT NOT NULL,
    month TINYINT NOT NULL,
    pickup_hour TINYINT NOT NULL,
    trip_count INT NOT NULL,
    total_revenue DECIMAL (12, 2) NOT NULL,
    avg_tip DECIMAL (10, 2) NOT NULL,
    avg_fare DECIMAL (10, 2) NOT NULL,
    PRIMARY KEY (year, month, pickup_hour)
);

CREATE TABLE zones (
	LocationID SMALLINT NOT NULL,
    borough VARCHAR(50),
    zone VARCHAR(100),
    service_zone VARCHAR(50),
    PRIMARY KEY (LocationID)
);

CREATE TABLE metrics_by_zone (
	year SMALLINT NOT NULL,
    month TINYINT NOT NULL,
    PULocationID SMALLINT NOT NULL,
    trip_count INT NOT NULL,
    total_revenue DECIMAL (12, 2) NOT NULL,
    avg_distance DECIMAL (10, 2) NOT NULL,
    PRIMARY KEY (year, month, PULocationID),
    CONSTRAINT fk_zone FOREIGN KEY (PULocationID) REFERENCES zones (LocationID)
);

CREATE TABLE metrics_by_day (
	pickup_date DATE NOT NULL,
    trip_count INT NOT NULL,
    total_revenue DECIMAL(12,2) NOT NULL,
    avg_tip DECIMAL(10,2) NOT NULL,
    avg_fare DECIMAL(10,2) NOT NULL,
    PRIMARY KEY (pickup_date)
);


















