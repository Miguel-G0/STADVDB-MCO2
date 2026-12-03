USE MCO2;

CREATE TABLE IF NOT EXISTS stop_event (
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

-- Transactional outbox: changes that could not be applied on an unreachable replica.
CREATE TABLE IF NOT EXISTS replication_log (
  log_id      BIGINT AUTO_INCREMENT PRIMARY KEY,
  txn_id      VARCHAR(36) NOT NULL,
  operation   ENUM('INSERT','UPDATE','DELETE') NOT NULL,
  row_key     BIGINT NOT NULL,
  payload     JSON NULL,
  target_node TINYINT NOT NULL,
  status      ENUM('PENDING','APPLIED','FAILED') NOT NULL DEFAULT 'PENDING',
  attempts    INT NOT NULL DEFAULT 0,
  last_error  VARCHAR(255) NULL,
  created_at  TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  applied_at  TIMESTAMP(3) NULL,
  INDEX idx_status_target (status, target_node, created_at)
) ENGINE=InnoDB;