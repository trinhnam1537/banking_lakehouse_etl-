# CHANGELOG ontology FinGraph

Phiên bản (semver) ghi vào cột `ontology_version` của mọi dòng `track_a_onto.*`.

| Loại thay đổi | Tăng | Hệ quả |
|---|---|---|
| Thêm lớp / quan hệ / nhãn, thêm mã nguồn vào `skos:notation` | minor (`1.x.0`) | Dựng lại đồ thị, dữ liệu cũ vẫn đúng nghĩa |
| Sửa nhãn, định nghĩa, chú thích | patch (`1.0.x`) | Chỉ catalog agent đổi |
| Đổi nghĩa, xoá lớp / quan hệ, đổi cách sinh `uid` | **major** | Dựng lại toàn bộ, kiểm lại trích dẫn agent và embedding |

## 1.2.0 (12-12-2026)

Luật thứ tự hạng: không chào sản phẩm hạng thấp hơn hạng khách đang giữ. Trước bản này 235 khách đang giữ thẻ vàng vẫn
được chào thẻ classic (đo trên gợi ý tháng 2023-11).

- Cá thể `fin:rule_classic_no_downgrade` (`fin:EligibilityRule`): thẻ classic chỉ chào khi `has_card_gold` ≤ 0.
- Diễn đạt bằng chính khung min/max của 1.1.0, nên hệ gợi ý (`serve.rule_mask`), lý do "vì sao không" (`rule_block`),
  SHACL (`ontology/shapes/eligibility.shacl.ttl`, sinh lại) và agent (`why_not`) nhận luật mà không sửa code.
- Minor: dữ liệu cũ vẫn đúng nghĩa. Gợi ý đang phục vụ chỉ đổi sau lần chấm kế tiếp (vòng tuần hoặc `mlops.ps1 approve`).

## 1.1.0 (05-12-2026)

Danh mục sản phẩm chào, luật đủ điều kiện và lý do gợi ý chuyển vào ontology (fingraph-docs/etl/ARCHITECTURE-ROLES.md): ontology là
nguồn duy nhất cho hệ gợi ý, portal, agent và mapping; trước đó danh mục lặp ở 5 nơi trong code.

- Annotation trên lớp sản phẩm: `fin:offerCode`, `fin:offerRank` (thứ tự = chỉ số `product` của model),
  `fin:assumedValue` (giả định), `fin:pitch`. Đặt cho `Loan`, `ClassicCard`, `JuniorCard`, `GoldCard`.
- Lớp `fin:EligibilityRule` + annotation `fin:appliesTo`, `fin:onFeature`, `fin:minValue`, `fin:maxValue`; 3 cá thể
  (thẻ vàng: số dư bình quân 3 tháng ≥ 50.000; vay: không thấu chi 3 tháng; thẻ junior: 25–60 tuổi).
- Lớp `fin:Reason`, quan hệ `fin:hasReason` (Recommendation → Reason), `fin:supportedBy` (Reason → bằng chứng),
  thuộc tính `fin:reasonType`, `fin:reasonText`.
- `tbox.json` có thêm mục `offers`. CQ4 trả lời bằng `hasReason` + luật.

## 1.0.0 (04-11-2026)

- TBox đầu tiên: bên tham gia (`Party`, `Person`, `Organization`, `Customer`, `SanctionedEntity`, `Bank`), `Account`,
  `ProductHolding` (n-ary), taxonomy sản phẩm 4 nhánh + `AnonymousProduct` (MBD), vị trí, `MerchantCategory`,
  AML (`LaunderingAttempt`, `Typology` + 8 kiểu hình SKOS), `Dataset`, `Recommendation`.
- 20 quan hệ đối tượng, 10 thuộc tính giá trị. Căn chỉnh FIBO ở `alignment/fibo.ttl`.
- 20 câu hỏi năng lực (`competency_questions.yml`).
