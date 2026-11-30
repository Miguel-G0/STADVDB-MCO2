USE MCO2;

CREATE TABLE stop_event (
  stop_event_key    BIGINT     NOT NULL,
  date_key          INT        NOT NULL,
  station_key       INT        NOT NULL,
  arrival_delay_min SMALLINT   NULL,
  arrival_cancelled TINYINT(1) NULL,
  version           INT        NOT NULL DEFAULT 1,
  updated_at        TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
                    ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (stop_event_key),
  INDEX idx_station (station_key)
) ENGINE=InnoDB;

CREATE TABLE replication_log (
  log_id      BIGINT AUTO_INCREMENT PRIMARY KEY,
  txn_id      VARCHAR(36) NOT NULL,
  operation   ENUM('INSERT','UPDATE','DELETE') NOT NULL,
  row_key     BIGINT NOT NULL,
  payload     JSON NULL,
  target_node TINYINT NOT NULL,
  status      ENUM('PENDING','APPLIED') NOT NULL DEFAULT 'PENDING',
  created_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  INDEX idx_status_target (status, target_node, created_at)
) ENGINE=InnoDB;