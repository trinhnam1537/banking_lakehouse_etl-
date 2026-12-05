-- Entry `berka_trans` (simple), SUA TAY: PARTITIONED BY months(ds_partition_date=trans_date) de tranh qua nhieu file nho theo ngay.
-- Loc theo ngay van duoc cat tia theo thang; runner van tu ADD COLUMNS cot moi (giong silver_corebank/trans.sql).
CREATE TABLE IF NOT EXISTS glue_catalog.silver_berka.trans (
    `trans_id` bigint,
    `account_id` int,
    `trans_date` date COMMENT 'Ngay nghiep vu',
    `trans_type_code` string COMMENT 'PRIJEM | VYDAJ | VYBER (loi goc)',
    `operation_code` string,
    `amount` decimal(18,2) COMMENT 'Luon duong; dau xem direction',
    `balance_after` decimal(18,2) COMMENT 'So du sau giao dich, co the am',
    `k_symbol` string,
    `counterparty_bank` string,
    `counterparty_account` bigint COMMENT '0 o nguon = khong co doi ung (rut tien mat / rut the) -> NULL',
    `direction` string,
    `signed_amount` decimal(18,2),
    `operation_type` string,
    `purpose` string,
    `is_overdraft` boolean,
    `is_berka_type_error` boolean COMMENT 'Loi goc Berka: rut tien ghi o cot type',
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
COMMENT 'So giao dich tai khoan (Berka goc) - su kien, append theo manifest'
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'write.delete.mode' = 'merge-on-read',
    'write.update.mode' = 'merge-on-read',
    'write.merge.mode' = 'merge-on-read'
);
