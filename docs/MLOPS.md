# Vòng MLOps của hệ gợi ý (corebank)

Tài liệu cho người vận hành: vòng hằng tuần làm gì, khi nào cần người, và xử lý ra sao khi có lỗi.
Mã: `recsys/v2/pipeline.py`. Hạ tầng: repo hạ tầng, `terraform/modules/recsys_train`.

> **Trạng thái (11-12-2026):** đang chạy trên Fargate, lịch Chủ nhật 22:00 đã bật. Vòng đầu `weekly-20261211-143503` mất 16,5 phút,
> ứng viên không đạt cổng nên giữ champion. `rollback` đã chạy thật (về chính champion hiện tại); `approve` chưa chạy thật.
> Vòng tuần chưa dựng lại đồ thị `onto`: khách mới chưa có trong đồ thị nhận gợi ý dự phòng theo độ phổ biến.

## 1. Một vòng

```
Chủ nhật 22:00 ─▶ ingest ─▶ check ─▶ score ─▶ có tháng nhãn mới? ─ không ─▶ email
                    │          │        │              └─ có ─▶ train ─▶ email (đạt thì chờ duyệt)
                    └──────────┴────────┴── lỗi ─▶ email, dừng; khách vẫn nhận gợi ý đang có
```

| Bước | Việc | Ghi vào đâu |
|---|---|---|
| `ingest` | Tua simulator tới đầu tháng nghiệp vụ kế tiếp; sourcing → silver → gold | Lake |
| `check` | Chặn nếu trùng khoá, thiếu hơn 5% khách so với tháng trước, thiếu số dư quá 5%, hoặc tháng mới cũ hơn tháng đang phục vụ | `run.json` |
| `score` | Chấm bằng champion, publish gold và DynamoDB, đọc lại để chắc đúng phiên bản | `state.json` |
| `train` | Tạo tập train, train ứng viên, so với champion | Registry, `retrain.md` |

Chấm trước, train sau: train lỗi không làm khách mất gợi ý mới.

**Vì sao tua simulator:** nhãn tính theo tháng. Nếu simulator chỉ đi 1 ngày mỗi ngày thì phần lớn các tuần không có gì mới để học.
Mỗi tuần thật vì vậy ứng với một tháng nghiệp vụ. Với dữ liệu thật thì bỏ `--advance`; vòng vẫn chạy hằng tuần nhưng chỉ train khi có thêm tháng đủ nhãn.

## 2. Chia tập và cổng thay champion

- **Cửa sổ tự trượt** theo tháng cuối có đủ nhãn: 6 tháng test mới nhất, 6 tháng valid ngay trước, còn lại là train.
- **Khoảng cách 3 tháng** ở cuối train và cuối valid, vì nhãn nhìn trước 3 tháng và sẽ lấn sang tập kế tiếp.
- **Bỏ các cặp đã được chào**, vì lượt mua ở đó do chính lời chào gây ra.

Ứng viên phải đạt cả ba điều kiện:

| Điều kiện | Ngưỡng |
|---|---|
| MAP@3 tốt hơn champion | Cận dưới CI 95% > 0, bootstrap theo khách |
| Hiệu chỉnh xác suất | ECE trung bình không tăng quá 0,005 |
| Từng nhóm khách | Không nhóm nào (từ 100 dòng có mua) giảm MAP@3 quá 0,02 |

Đạt cũng **chưa** thay champion: phải có người duyệt. Ngưỡng ECE và ngưỡng nhóm khách là giả định ban đầu, chưa được hiệu chỉnh qua nhiều vòng.

## 3. Việc của người vận hành

Chạy ở repo hạ tầng, cần credential data engineer còn hạn.

```powershell
.\scripts\mlops.ps1 status
.\scripts\mlops.ps1 report <run_id>       # đọc trước khi duyệt
.\scripts\mlops.ps1 approve <run_id>      # thay champion, chấm lại, publish
.\scripts\mlops.ps1 rollback <phien_ban>  # quay về bản cũ, chấm lại, publish
.\scripts\mlops.ps1 run                   # chạy một vòng ngay
```

`approve` từ chối nếu ứng viên không đạt, đã được duyệt, hoặc champion đã đổi sau khi so sánh.
**Không chạy khi cần số liệu đứng yên** (demo, chụp số cho báo cáo): mỗi vòng thay gợi ý đang phục vụ.

## 4. Dữ liệu trên S3

`s3://<bucket>/_ops/recsys/`:

- `registry/<miền>/<phiên bản>/`: mô hình và model card. `registry/<miền>/CHAMPION` trên S3 là bản gốc; bản trong git chỉ để đọc.
- `runs/corebank/state.json`: mốc nhãn của lần train gần nhất, tháng và phiên bản đang phục vụ.
- `runs/corebank/<run_id>/`: `run.json` (trạng thái, ai duyệt, bản code), `retrain.md`.

## 5. Giới hạn

- **Santander không nằm trong vòng này:** dữ liệu tĩnh, không có tháng mới. Train khi cần bằng `recsys.v2.run` ([RECSYS-SANTANDER.md](RECSYS-SANTANDER.md)).
- **Trôi dữ liệu (PSI) được báo cáo, không tự kích train.** Điều kiện train là có tháng nhãn mới.
- **Mô hình được thăng hạng không học lại trên 12 tháng valid và test**, nên luôn chậm hơn dữ liệu mới nhất.
