"""Luồng nóng trên máy nguồn: Kafka -> Iceberg staging (stg_stream.card_events) -> DynamoDB.

    iceberg_sink   (systemd fingraph-stream-iceberg, chạy liên tục)  Kafka card.authorizations -> Iceberg, chỉ append
    dynamo_upsert  (systemd timer fingraph-stream-dynamo, 1 phút)    Iceberg -> DynamoDB stream-txn-state, stream-card-profile

Vì sao không Glue Streaming: tối thiểu 2 DPU chạy liên tục (~630 USD/tháng) và Glue ngoài VPC không tới được broker.
Tài liệu: fingraph-docs/etl/STREAMING-ICEBERG.md
"""
