-- silver_corebank.reco_event — su kien kenh cua he goi y tu Reco API (impression / click / accept / dismiss).
-- Sinh tu entry `corebank_reco_event` (simple append). Khoa: event_id. Noi rec_uid -> track_a_gold.reco_topk.
CREATE TABLE IF NOT EXISTS glue_catalog.silver_corebank.reco_event (
    `event_id` string COMMENT 'Ma su kien (uuid, Lambda sinh)',
    `client_id` string COMMENT 'Khach core banking',
    `event` string COMMENT 'impression | click | accept | dismiss',
    `rec_uid` string COMMENT 'Goi y duoc phan hoi (= reco_topk.rec_uid)',
    `product` string COMMENT 'Ma san pham chao',
    `channel` string COMMENT 'rm_portal | customer_app | api | email | call_center',
    `event_ts` timestamp COMMENT 'Thoi diem kenh bao (UTC)',
    `received_at` timestamp COMMENT 'Thoi diem API nhan (UTC)',
    `caller_role` string COMMENT 'Role IAM goi API',
    `event_date` date COMMENT 'Ngay API nhan',
    `ds_key` string COMMENT 'Khoa nghiep vu bam SHA-256 (technical.keys)',
    `ds_hash` string COMMENT 'Bam cac cot nghiep vu — phat hien thay doi',
    `ds_record_status` string COMMENT 'I=moi, U=doi, D=xoa, N=khong doi (scd4a)',
    `ds_partition_date` date COMMENT 'Ngay du lieu (technical.partition_date)',
    `ds_cdc_index` bigint COMMENT 'Thu tu CDC: micro-giay hoac so tang dan',
    `ds_etl_timestamp` timestamp COMMENT 'Thoi diem ghi',
    `ds_etl_job_id` string COMMENT 'run_id cua lan chay ghi dong nay',
    `ds_source` string COMMENT 'Manifest (hoac prefix) ma dong nay den tu'
)
USING iceberg
PARTITIONED BY (months(ds_partition_date))
COMMENT 'He goi y - su kien kenh (impression / click / accept / dismiss) tu Reco API'
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read'
);
