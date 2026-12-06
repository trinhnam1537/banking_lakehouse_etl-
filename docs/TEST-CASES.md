# Catalog test case hệ thống FinGraph

Danh mục case kiểm thử **xuyên tầng** (nguồn → silver → ontology/KG → gợi ý/agent). Test đơn vị của từng module nằm
trong `tests/<tầng>/` và không liệt kê ở đây. Agent tester (`.claude/agents/tester.md`) bổ sung file này; người duyệt
qua PR như mã.

- **Chế độ**: `offline` chạy trong CI, không chạm AWS. `live_dev` là SQL chỉ đọc trên dev, bật bằng
  `$env:FINGRAPH_LIVE_DEV="1"`, cần phiên MFA. `manual` do người làm theo bước.
- **Mức độ** (khi case trượt): S1 dữ liệu sai lặng lẽ · S2 lỗi không cảnh báo / mất idempotency · S3 thiếu phòng thủ · S4 tài liệu lệch.
- **Trạng thái**: `auto` (có test), `manual`, `planned` (chưa viết), `xfail` (đang bắt lỗi đã biết, kèm BUG id).

Chạy:
```powershell
python -m pytest tests/system -m offline -v
$env:FINGRAPH_LIVE_DEV = "1"; python -m pytest tests/system -m live_dev -v   # sau assume-all.ps1
```

---

## Khuôn một case

```markdown
### TC-<NHÓM>-<số>: <tên ngắn>
| Mục | Nội dung |
|---|---|
| Mục tiêu | Lỗi nào case này bắt, ai bị ảnh hưởng nếu lỗi lọt |
| Chế độ / Mức độ / Trạng thái | offline \| live_dev \| manual · S1..S4 · auto \| manual \| planned \| xfail |
| Tiền điều kiện | Dữ liệu, persona, công tắc cần có |
| Tham số | Giá trị đầu vào (kèm giá trị biên) |
| Bước | 1. ... 2. ... |
| Kết quả mong đợi | Con số / thông báo cụ thể |
| Đối soát | SQL hoặc lệnh |
| Test | `tests/system/<file>.py::<test>` |
```

Nhóm: TRG kích hoạt · PAR tham số · CNT đối soát số lượng · IDM lặp lại an toàn · SCD lịch sử · DQ chất lượng ·
KG đồ thị · LIN lineage · ANM bất thường · SEC phân quyền · REC gợi ý.

---

## Tổng hợp

| ID | Tên | Chế độ | Mức độ | Trạng thái | Test |
|---|---|---|---|---|---|
| TC-LIN-01 | Dataset silver đọc đều có entry sourcing ghi | offline | S1 | auto | `test_lineage_contract.py::test_lin01_*` |
| TC-LIN-02 | Bảng silver mà ontology đọc đều có entry silver | offline | S1 | auto | `test_lin02_*` |
| TC-LIN-03 | Bảng nguồn của đồ thị đang bật ở silver | offline | S2 | auto | `test_lin03_*` |
| TC-LIN-04 | Bảng nguồn của node có khoá và chặn trùng khoá | offline | S1 | auto | `test_lin04_*` |
| TC-LIN-05 | Cột mapping dùng có trong silver | offline | S2 | auto | `test_lin05_*` |
| TC-LIN-06 | Mapping chỉ đọc database của nguồn mình | offline | S1 | auto | `test_lin06_*` |
| TC-KG-L01 | uid duy nhất | live_dev | S1 | auto | `test_kg_live.py::test_kg_l01_*` |
| TC-KG-L02 | triple_id duy nhất | live_dev | S1 | auto | `test_kg_l02_*` |
| TC-KG-L03 | entity và triple cùng một lần dựng | live_dev | S2 | auto | `test_kg_l03_*` |
| TC-KG-L04 | Không cạnh mồ côi | live_dev | S1 | auto | `test_kg_l04_*` |
| TC-KG-L05 | Mọi predicate đã khai trong TBox | live_dev | S1 | auto | `test_kg_l05_*` |
| TC-KG-L06 | Mọi lớp node đã khai trong TBox | live_dev | S1 | auto | `test_kg_l06_*` |
| TC-KG-L07 | Khoảng hiệu lực hợp lệ, không ở tương lai | live_dev | S1 | auto | `test_kg_l07_*` |
| TC-KG-L08 | Cạnh không thời điểm đều có lý do (TIMELESS) | live_dev | S2 | auto | `test_kg_l08_*` |
| TC-KG-L09 | Đối soát silver ↔ đồ thị (khách, tài khoản, OWNER, DISPONENT) | live_dev | S1 | auto | `test_kg_l09_*` |
| TC-KG-L10 | Đồ thị không cũ hơn silver | live_dev | S2 | auto | `test_kg_l10_*` |
| TC-KG-L11 | same_as không tự trỏ, đủ tin cậy | live_dev | S1 | auto | `test_kg_l11_*` |
| TC-SCD-L01 | SCD2 corebank: một bản hiện hành mỗi khoá | live_dev | S1 | auto | `test_silver_live.py::test_slv_l01_*` |
| TC-SCD-L02 | SCD2: bản hiện hành mở tới 9999-12-31, bản cũ đã đóng | live_dev | S1 | auto | `test_slv_l02_*` |
| TC-SCD-L03 | SCD2: phiên bản cùng khoá không chồng thời gian | live_dev | S1 | auto | `test_slv_l03_*` |

Các nhóm TRG, PAR, CNT (nguồn ↔ landing ↔ silver), IDM, ANM, SEC, REC: tester bổ sung qua `/test-system <phạm vi>`.

---

## Chi tiết

### TC-LIN-01: Dataset silver đọc đều có entry sourcing ghi
| Mục | Nội dung |
|---|---|
| Mục tiêu | Đổi `target.dataset` ở sourcing mà quên silver: silver đọc landing rỗng, job vẫn SUCCEEDED với 0 dòng, đồ thị dựng lại thiếu node |
| Chế độ / Mức độ / Trạng thái | offline · S1 · auto |
| Bước | Gom `target.dataset` của mọi entry `sourcing_etl/sources/**`; gom `source.dataset` của `silver_etl/entries/**` |
| Kết quả mong đợi | Tập silver ⊆ tập sourcing (ngoại lệ phải khai trong `LANDING_WITHOUT_SOURCING` kèm lý do) |
| Test | `tests/system/test_lineage_contract.py::test_lin01_moi_dataset_silver_doc_deu_co_entry_sourcing_ghi` |

### TC-LIN-04: Bảng nguồn của node có khoá và chặn trùng khoá
| Mục | Nội dung |
|---|---|
| Mục tiêu | `uid = sha256(lớp|nguồn|khoá)`: khoá silver trùng làm hai dòng nguồn thành một node mà không báo lỗi |
| Chế độ / Mức độ / Trạng thái | offline · S1 · auto |
| Kết quả mong đợi | Mọi bảng nguồn của entity (mục `from:`) khai `technical.keys`; writer `simple` có `quality.duplicate_keys: fail` |
| Test | `test_lineage_contract.py::test_lin04_bang_nguon_cua_node_co_khoa_va_chan_trung_khoa` |

### TC-KG-L09: Đối soát silver ↔ đồ thị
| Mục | Nội dung |
|---|---|
| Mục tiêu | Silver đổi sau lần dựng đồ thị, hoặc mapping lọc mất dòng: agent đếm khách/tài khoản sai |
| Chế độ / Mức độ / Trạng thái | live_dev · S1 · auto |
| Tiền điều kiện | Phiên MFA, persona data engineer, `track_a_onto` đã dựng |
| Tham số | 4 cặp: khách Berka; tài khoản Berka (`natural_key LIKE 'account_id=%'`, bỏ tài khoản đối tác ngoài); `holdsAccount` = `disp.is_owner`; `isAuthorizedOn` = `disp_type = 'DISPONENT'` |
| Kết quả mong đợi | Hai phía bằng nhau, lệch = 0 |
| Đối soát | Diff khoá: `.claude/skills/test-system/reference/test-design.md` mục 2 |
| Test | `test_kg_live.py::test_kg_l09_doi_soat_silver_va_do_thi[...]` |

### TC-KG-L10: Đồ thị không cũ hơn silver
| Mục | Nội dung |
|---|---|
| Mục tiêu | Silver đã nạp dữ liệu mới nhưng đồ thị chưa dựng lại: agent và gợi ý chạy trên dữ liệu cũ mà không ai biết |
| Chế độ / Mức độ / Trạng thái | live_dev · S2 · auto |
| Kết quả mong đợi | `max(entity.recorded_at)` ≥ `max(committed_at)` của snapshot `silver_berka.disp` |
| Test | `test_kg_live.py::test_kg_l10_do_thi_khong_cu_hon_silver` |

### TC-SCD-L03: Phiên bản SCD2 không chồng thời gian
| Mục | Nội dung |
|---|---|
| Mục tiêu | Đồ thị lấy `valid_from`/`valid_to` corebank từ SCD2: hai phiên bản chồng nhau thì truy vấn "tại ngày D" ra hai dòng, cạnh bị nhân đôi |
| Chế độ / Mức độ / Trạng thái | live_dev · S1 · auto |
| Kết quả mong đợi | Với mọi khoá, `lead(ds_valid_from) >= ds_valid_to` |
| Test | `test_silver_live.py::test_slv_l03_cac_phien_ban_khong_chong_nhau[...]` |
