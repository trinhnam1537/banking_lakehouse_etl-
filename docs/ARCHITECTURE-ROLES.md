# Ontology, Knowledge Graph, hệ gợi ý và AI agent: ai làm gì

Tài liệu này chốt ranh giới giữa bốn thành phần thường bị nói lẫn với nhau. Mỗi thành phần có một trách nhiệm. Mọi
trao đổi giữa chúng đi qua một hợp đồng dữ liệu cụ thể (bảng, file, id), không qua hiểu ngầm.

Một câu cho mỗi lớp:

- **Ontology** trả lời: *"Khái niệm này nghĩa là gì, và luật nghiệp vụ nào áp cho nó?"*
- **Knowledge Graph** trả lời: *"Điều gì đúng về khách này, khi nào, và căn cứ vào đâu?"*
- **Hệ gợi ý** trả lời: *"Nên chào gì, khả năng nhận bao nhiêu, vì sao, và vì sao không chào thứ khác?"*
- **AI agent** trả lời: *"Diễn đạt các câu trả lời trên cho người hỏi, có trích dẫn kiểm chứng được."*

## 1. Bảng trách nhiệm

| Lớp | Sở hữu | Ghi ra | Đọc vào | KHÔNG làm |
|---|---|---|---|---|
| **Ontology** (`ontology/fingraph.ttl` → `transforms/onto/tbox.json`) | Từ vựng (lớp, quan hệ, nhãn vi/en); taxonomy sản phẩm; **danh mục sản phẩm chào** (mã, thứ tự, giá trị giả định, lời chào); **luật đủ điều kiện** | `tbox.json` (có mục `offers`), catalog agent `agent/catalog/catalog.json` | Không đọc gì; người duyệt sửa TTL | Chứa dữ kiện về khách, chứa điểm mô hình |
| **Knowledge Graph** (`track_a_onto.entity`, `triple`; Neptune là bản chiếu cho truy vấn nhiều bước) | **Dữ kiện có thời điểm**: khách giữ sản phẩm gì từ khi nào, tài khoản, vị trí, quan hệ sở hữu, AML; **bằng chứng suy diễn** (bao đóng vùng, chuyển tiếp sản phẩm); **bản chép** của gợi ý và lý do dưới dạng node | `entity`, `triple`, `closure`, `product_transition` | silver (qua mapping YAML), gold `reco_*` | Chấm điểm, ra quyết định chào |
| **Hệ gợi ý** (`recsys/v2`) | Mô hình chấm điểm, hiệu chỉnh xác suất; **chính sách** (luật, cool-down, ngưỡng, giá trị kỳ vọng); **lý do có cấu trúc** (giá trị thật, so với nhóm, bằng chứng) | gold `reco_topk`, `reco_reason` (id tất định), model card, báo cáo | Đặc trưng gold (khách × tháng); danh mục + luật từ `tbox.json`; dữ kiện "đang giữ" | Viết cứng danh mục hay câu chữ; tự định nghĩa sản phẩm |
| **AI agent** (`agent/`) | Hội thoại; chọn tool; **trích dẫn**; ghi phản hồi | Nhật ký kiểm toán, sự kiện phản hồi | Tool hẹp trên KG (`customer_360`, `neighborhood`…), gợi ý + lý do, catalog (`describe`) | Tự tính điểm, tự bịa lý do, đọc dữ liệu ngoài quyền persona |

**Quản trị** cắt ngang cả bốn lớp: Lake Formation quyết ai đọc được dòng / cột nào. Không lớp nào tự lọc.

## 2. Hợp đồng dữ liệu giữa các lớp

```
                ontology/fingraph.ttl  (người duyệt sửa)
                        │  python -m transforms.onto.tbox
                        ▼
             tbox.json: classes, properties, concepts, OFFERS (+ rules)
        ┌───────────────┼──────────────────────────┬───────────────────────┐
        ▼               ▼                          ▼                       ▼
  mapping YAML     recsys/v2/config.py       apps/portal/data.py     agent/catalog (describe,
  (kiểm tĩnh       (Domain.products,         (RECO_PRODUCTS, nhãn)   product_catalog, why_not)
   domain/range)    Domain.rules)
        │               │
        ▼               ▼
  track_a_onto     gold reco_topk / reco_reason ──(mapping)──► node fin:Recommendation, fin:Reason
  (KG: dữ kiện)         │                                       (cùng uid: KG là bản chép kiểm toán)
        │               ▼
        └──────► AI agent: đọc gợi ý + lý do, lấy bằng chứng (holding triple, vùng) từ KG, trích dẫn uid
```

| Hợp đồng | Bên ghi | Bên đọc | Bảo đảm bằng |
|---|---|---|---|
| `tbox.json["offers"]`: mã, thứ tự, lớp, giá trị, lời chào, luật | Ontology (biên dịch) | Hệ gợi ý, portal, agent, mapping | `tests/recsys/test_offers.py`; `tbox --check` trong CI |
| Uid tất định `make_uid(class, source, natural_key)` | Hệ gợi ý (Python) và KG (Spark) | Agent (trích dẫn) | Cùng hàm `transforms/onto/ids.py`; test so khớp Python và Spark |
| gold `reco_topk` / `reco_reason` | Hệ gợi ý (persona analyst) | Portal, agent, mapping KG | Lake Formation lọc dòng cho khách |
| `track_a_onto.triple` (holding, vị trí) | KG | Hệ gợi ý (bằng chứng), agent | Nghiệm thu `scripts/onto_acceptance.py` |

**Vì sao gợi ý nằm ở gold MÀ VẪN chép lên KG.**
- Gold là nơi phục vụ: mới sau mỗi lần chấm, có lọc dòng cho khách.
- KG là nơi kiểm toán và liên kết: gợi ý nối với khách, sản phẩm và bằng chứng trên cùng một đồ thị, truy vết được "ai được gợi ý gì, khi nào, bởi mô hình nào, dựa trên dữ kiện nào".

Hai nơi dùng chung một uid, nên agent trích dẫn được một id duy nhất, đọc từ nơi nào cũng được.

## 3. Danh mục sản phẩm và luật: vì sao đặt trong ontology

Trước bản 1.1.0, danh sách 4 sản phẩm chào lặp ở 5 nơi:
- TBox;
- `recsys/v2/config.py`;
- `recsys/v2/graph.py`;
- biểu thức CASE trong mapping;
- `apps/portal/data.py`.

Luật đủ điều kiện là 3 hàm lambda trong code: agent không đọc được, nên không trả lời được câu "vì sao không chào thẻ vàng".

Từ 1.1.0, ontology giữ hai thứ này:

| Khái niệm | Cách biểu diễn trong TTL |
|---|---|
| Sản phẩm chào | Annotation trên lớp: `fin:offerCode`, `fin:offerRank`, `fin:assumedValue`, `fin:pitch` |
| Luật đủ điều kiện | Cá thể `fin:EligibilityRule`: `fin:appliesTo`, `fin:onFeature`, `fin:minValue`, `fin:maxValue`, `skos:definition@vi` |
| Lý do gợi ý | Lớp `fin:Reason`, quan hệ `fin:hasReason`, `fin:supportedBy`, thuộc tính `fin:reasonType`, `fin:reasonText` |

Đổi danh mục hay luật thì sửa TTL, chạy `python -m transforms.onto.tbox`, rồi chấm lại. Không phải sửa code.

Riêng `fin:offerRank` là chỉ số `product` mà mô hình đã học: đổi thứ tự tức là phải huấn luyện lại.

Phân biệt hai danh sách sản phẩm:
- **Sản phẩm có trong dữ liệu** (6 cái, gồm thanh toán hộ gia đình và bảo hiểm) là nhãn mà gold theo dõi.
- **Sản phẩm được chào** (4 cái) là những sản phẩm có `fin:offerCode`.

Hai sản phẩm chỉ có trong dữ liệu không được chào, vì nhãn của chúng lệch do giai đoạn mở tài khoản (RECSYS.md mục 4.3). Chúng vẫn là bằng chứng "đang giữ".

## 4. Lý do gợi ý: lớp nào cung cấp phần nào

| Loại lý do (`reason_type`) | Câu mẫu | Ai tính | Bằng chứng trích dẫn |
|---|---|---|---|
| `behaviour` | "Số dư bình quân 3 tháng 82.000 CZK, cao hơn 85% khách; người từng mở thẻ vàng có trung vị 71.000 CZK" | Hệ gợi ý (SHAP chọn đặc trưng, giá trị thật từ gold) | `reason_uid` |
| `holding` | "Đang dùng thanh toán định kỳ từ 08/1993" | Hệ gợi ý chọn; dữ kiện lấy từ KG | holding triple trên KG |
| `peer_region` | "Tỉ lệ dùng thẻ classic ở vùng Praha gấp 1,4 lần cả nước" | Hệ gợi ý; vùng lấy từ KG (bao đóng `partOf`) | uid vùng |
| `rule_pass` / `rule_block` | "Số dư bình quân 3 tháng 32.000 CZK < 50.000 CZK: chưa đủ điều kiện thẻ vàng" | Hệ gợi ý áp luật của ontology | IRI luật (`fin:rule_gold_min_balance`) |

Nguyên tắc:

1. **Không dùng đặc trưng nhạy cảm làm lý do.** Giới tính, tuổi, vùng, tháng trong năm không bao giờ được nêu, kể cả khi SHAP của chúng lớn. Phần đóng góp của chúng được ghi lại để báo cáo công bằng.
2. **Lý do phải trung thực với mô hình.** Lý do nêu đúng chiều SHAP, và con số hiển thị đúng bằng giá trị trong dòng đặc trưng (có test).
3. **Không bịa bằng chứng đồ thị.** Cạnh `fin:frequentlyFollowedBy` chỉ ghi khi lift ≥ 1,1 và n ≥ 30. Với Berka, mọi lift hiện nhỏ hơn 1 (ONTOLOGY-BUILD O9), nên chưa có cạnh nào và lý do loại này chưa xuất hiện. Kết quả thí nghiệm O10 (RECSYS-V2 mục 3.4): đặc trưng đồ thị không làm mô hình chính xác hơn. Giá trị của KG đối với gợi ý nằm ở **bằng chứng và kiểm toán**, không ở độ chính xác.

## 5. Trạng thái (05-12-2026)

| Hạng mục | Trạng thái | Bằng chứng |
|---|---|---|
| Danh mục + luật trong ontology 1.1.0; config, portal, graph.py, agent đọc từ `tbox.json` | Xong | `tests/recsys/test_offers.py` |
| Lý do có cấu trúc + "vì sao không" (`recsys/v2/explain.py`, `track_a_gold.reco_reason`) | Xong | `reports/corebank/explain_eval.md`: trung thực 100%, 0 lý do nhạy cảm, "vì sao không" 100% |
| Gợi ý corebank ở tháng live, một lệnh làm mới (`recsys/v2/refresh.py`) | Xong | `reco_topk` 4.168 gợi ý / 4.534 khách, tháng 2023-01; `reports/corebank/drift.md` |
| Khách đọc gợi ý + lý do của mình (Lake Formation lọc dòng) | Xong | `lf-check.py` 17/17 (repo hạ tầng) |
| KG: `fin:Recommendation` / `fin:Reason` corebank, cùng uid với gold; `supportedBy` lớp sản phẩm đang giữ | Xong | test Spark `test_goi_y_corebank_cung_uid_voi_gold...`; nghiệm thu đồ thị |
| Agent: `recommend` (lý do + triple `hasHolding` thật), `why_not`, `product_catalog`, metric `reco_by_product`; agent khách | Xong | câu A23–A28, D09 (`agent/eval/results/`) |
| Một bộ gợi ý duy nhất trong portal (bỏ baseline theo nhóm ở Khách 360) | Xong | AppTest các trang RM, Khách 360, Chiến dịch, "Ưu đãi cho bạn" |
| `supportedBy` cho lý do so với vùng; "vì sao không" trên KG | Chưa | RECSYS-V2 mục 12.4 |
