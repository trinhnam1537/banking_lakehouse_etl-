# Đo hiệu năng FinGraph (2026-12-12)

Sinh bởi `scripts/perf_bench.py` (persona `fg-de-mcp`, chỉ đọc). Đo từ máy cá nhân tới `ap-southeast-1`, nên mọi con số gồm cả độ trễ mạng Việt Nam → Singapore.
Phân vị theo hạng gần nhất. Lần gọi đầu của mỗi loại là làm nóng, không tính.

## 1. Thời gian phản hồi truy vấn

| Truy vấn | Số lần | p50 (ms) | p95 (ms) | Lớn nhất (ms) | Athena engine p50 / p95 (ms) | Quét (MB) |
|---|---:|---:|---:|---:|---|---:|
| Reco API (Lambda URL + DynamoDB), máy cá nhân → AWS | 30 | 250.8 | 307.3 | 503.9 |  |  |
| DynamoDB GetItem, máy cá nhân → AWS | 30 | 57.5 | 79.3 | 79.5 |  |  |
| Athena: Tra gợi ý 1 khách (Iceberg, gold) | 8 | 1,057.4 | 1,894.7 | 1,894.7 | 657 / 1404 | 0.05 |
| Athena: Hồ sơ 360 một khách trên đồ thị (entity + triple) | 8 | 2,176.6 | 6,130.5 | 6,130.5 | 1779 / 5738 | 131.93 |
| Athena: Đồ thị 2 bước: vụ rửa tiền → tài khoản → chủ sở hữu | 8 | 1,998.8 | 2,733.4 | 2,733.4 | 1542 / 2274 | 69.52 |
| Athena: Tổng hợp toàn đồ thị: số đỉnh nguồn khác nhau theo quan hệ (8,4 triệu cạnh) | 8 | 1,894.7 | 3,601.5 | 3,601.5 | 1370 / 3237 | 124.44 |
| Athena: Tổng hợp bảng lớn: Santander theo tháng × phân khúc (13,6 triệu dòng) | 8 | 1,926.3 | 2,199.1 | 2,199.1 | 1377 / 1744 | 21.11 |

Lần gọi Reco API đầu tiên (có thể dính khởi động lạnh của Lambda): 369.9 ms.

## 2. So sánh công nghệ: tra gợi ý của một khách

Cùng một câu hỏi "khách X được gợi ý gì", ba đường phục vụ:

| Đường | p50 (ms) | p95 (ms) | Gấp mấy lần DynamoDB (p50) |
|---|---:|---:|---:|
| DynamoDB GetItem, máy cá nhân → AWS | 57.5 | 79.3 | 1.0 |
| Reco API (Lambda URL + DynamoDB), máy cá nhân → AWS | 250.8 | 307.3 | 4.4 |
| Athena: Tra gợi ý 1 khách (Iceberg, gold) | 1,057.4 | 1,894.7 | 18.4 |
| Athena: Hồ sơ 360 một khách trên đồ thị (entity + triple) | 2,176.6 | 6,130.5 | 37.9 |

Đọc: DynamoDB cho tra cứu theo khoá (kênh khách, Reco API); Athena trên Iceberg cho phân tích và truy vết (time travel, Lake Formation lọc dòng/cột), không dùng cho đường phản hồi tức thời.

## 3. So sánh cấu hình Glue (từ lịch sử chạy, không chạy thêm job)

Chỉ các transform từng chạy với ít nhất hai cấu hình worker. USD = DPU-giờ × 0.44.

**Không phải thí nghiệm có kiểm soát:** các cấu hình chạy ở những ngày khác nhau, dữ liệu vào có thể đã lớn lên (vd đồ thị 0,27 triệu node ngày 06-11, 3,4 triệu node từ 22-11). Đọc kèm cột Ngày; muốn kết luận về mở rộng ngang thì chạy cùng một bộ dữ liệu với nhiều cấu hình.

| Job | Transform / bảng | Worker | Số lần | Ngày | Thời gian trung vị (s) | DPU-giờ | USD / lần |
|---|---|---|---:|---|---:|---:|---:|
| `fingraph-dev-onto-spark` | `onto.build_graph` | 2 × G.1X | 1 | 06-11..06-11 | 267 | 0.148 | 0.065 |
| `fingraph-dev-onto-spark` | `onto.build_graph` | 4 × G.2X | 6 | 22-11..06-12 | 608 | 1.352 | 0.595 |
| `fingraph-dev-onto-spark` | `onto.build_graph` | 10 × G.1X | 4 | 07-11..07-11 | 457 | 1.269 | 0.559 |
| `fingraph-dev-onto-spark` | `onto.derive` | 4 × G.1X | 4 | 07-11..07-11 | 110 | 0.122 | 0.054 |
| `fingraph-dev-onto-spark` | `onto.derive` | 4 × G.2X | 5 | 22-11..06-12 | 77 | 0.171 | 0.075 |
| `fingraph-dev-onto-spark` | `onto.export_neptune` | 2 × G.1X | 3 | 07-11..22-11 | 188 | 0.104 | 0.046 |
| `fingraph-dev-onto-spark` | `onto.export_neptune` | 10 × G.1X | 1 | 07-11..07-11 | 143 | 0.397 | 0.175 |

## 4. Độ trễ streaming

Đo riêng bằng `scripts/stream-latency.ps1` (repo hạ tầng) khi streaming đang bật (cột `kafka_ts` = thời điểm Kafka nhận tin; thời điểm giao dịch trong simulator là đồng hồ mô phỏng nên không dùng để đo độ trễ).
