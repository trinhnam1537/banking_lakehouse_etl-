# Luật đủ điều kiện: một đặc tả trong ontology, kiểm bằng SHACL (corebank, 2026-12-06)

Shape `ontology/shapes/eligibility.shacl.ttl` sinh tự động từ 3 cá thể `fin:EligibilityRule` trong `ontology/fingraph.ttl`. Sinh bởi `python -m transforms.onto.eligibility_shacl`.

Tháng 2023-10-01: 5,862 khách, 18,643 cặp ứng viên (khách × sản phẩm chưa giữ), 5,594 vi phạm; pySHACL 54.2 s.

| So khớp | Kết quả |
|---|---|
| SHACL so với luật Python (`serve.rule_mask`) | **khớp 100%**: 5,594 / SHACL 5,594 / Python 5,594 |
| SHACL so với dòng `rule_block` của gold `reco_reason` | gold 5,594, trùng 5,594; SHACL thêm 0 |

| Luật | Số vi phạm |
|---|---:|
| `fin:rule_gold_min_balance` | 2,636 |
| `fin:rule_junior_age` | 1,885 |
| `fin:rule_loan_no_overdraft` | 1,073 |

**Đọc kết quả.**
- **Một đặc tả trong ontology, hai cài đặt tương đương.** Luật đủ điều kiện chỉ khai báo một lần trong TTL (`fin:EligibilityRule`). Python (`serve.rule_mask`) dùng đặc tả đó để **phục vụ**; SHACL dùng nó để **kiểm và giải thích**: mỗi vi phạm là một câu "vì sao không", thông điệp lấy từ `skos:definition` của luật.
- **Hai cài đặt cho cùng kết quả** trên mọi cặp ứng viên, và khớp dòng `rule_block` đã publish trên gold (khi cùng tháng chấm).
- **SHACL không đặt trên đường phục vụ.** pySHACL mất khoảng 14–54 s cho 5,8 nghìn khách (tuỳ máy đang bận); Python vector hoá chỉ mất vài mili-giây. Vai trò của SHACL là kiểm định kỳ và tài liệu hoá luật.
- **Đổi ngưỡng chỉ sửa TTL** (ví dụ số dư thẻ vàng): shape sinh lại; hệ gợi ý, agent và portal đọc cùng đặc tả.
- Mỗi sản phẩm hiện có một luật, nên một cặp có tối đa một vi phạm.
