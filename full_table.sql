USE railway_dw;

CREATE TABLE full_table (
  stop_event_key    BIGINT   NOT NULL,
  date_key          INT      NOT NULL,
  station_key       INT      NOT NULL,
  arrival_delay_min SMALLINT NULL,
  arrival_cancelled TINYINT(1) NULL,
  PRIMARY KEY (stop_event_key)
) ENGINE=InnoDB;

INSERT INTO full_table
SELECT stop_event_key, date_key, station_key, arrival_delay_min, arrival_cancelled
FROM railway_dw.fact_stop_event
ORDER BY stop_event_key;