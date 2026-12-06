-- CHỈ cho stack local: user chỉ đọc etl_reader; phải chạy TRƯỚC simulators/corebank/schema.sql (05- < 10-) vì schema GRANT cho role này.
CREATE ROLE etl_reader LOGIN PASSWORD 'etl_reader';
