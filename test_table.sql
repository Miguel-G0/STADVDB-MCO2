CREATE TABLE test_table LIKE full_table;

INSERT INTO test_table
SELECT * FROM full_table
WHERE stop_event_key % 40 = 0;