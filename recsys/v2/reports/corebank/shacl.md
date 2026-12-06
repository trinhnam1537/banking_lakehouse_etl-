# Luật đủ điều kiện bằng SHACL, sinh từ ontology (corebank, 2026-12-06)

Shape: `ontology/shapes/eligibility.shacl.ttl`, sinh từ 3 cá thể `fin:EligibilityRule` trong `ontology/fingraph.ttl`. Sinh bởi `python -m transforms.onto.eligibility_shacl`.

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
- **Ontology không chỉ mô tả mà ra quyết định.** Luật đủ điều kiện sống trong TTL; shape SHACL sinh tự động; kết quả vi phạm chính là câu "vì sao không" (thông điệp lấy từ `skos:definition` của luật).
- **Cùng kết quả với cài đặt Python** trên mọi cặp ứng viên, nên hai cách là một đặc tả.
- **Đổi luật chỉ cần sửa TTL** (ví dụ ngưỡng thẻ vàng): shape, hệ gợi ý, agent và portal cùng đổi.
- **Khớp cả dòng `rule_block` đã publish trên gold** (khi cùng tháng chấm): câu "vì sao không" mà RM, khách và agent thấy đúng là kết quả kiểm SHACL. Mỗi sản phẩm hiện chỉ có một luật, nên một cặp có tối đa một vi phạm.
