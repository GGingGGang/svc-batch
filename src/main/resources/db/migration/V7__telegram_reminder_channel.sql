-- Append only: existing enum ordinals and the dispatch default must remain stable.
ALTER TABLE reminder_dispatch
  MODIFY COLUMN channel ENUM('push','email','telegram') NOT NULL DEFAULT 'push';

ALTER TABLE reminder_attempt
  MODIFY COLUMN channel ENUM('push','email','telegram') NOT NULL;
