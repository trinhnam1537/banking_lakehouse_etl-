# Độ phủ câu hỏi năng lực trên đồ thị (2026-12-12)

Sinh bởi `scripts/cq_coverage.py` (chỉ đọc, persona `fg-de-mcp`), ontology TBox 1.2.0, dữ liệu 1.1.0, đồ thị run `jr_5b792d9958e8fd1bd96bedb5b99e299d71a1ebc94a59aaddab8f4d3743a6d013`.

**17/20 câu trả lời được** (13 trên dữ liệu, 4 bằng TBox); 3 câu thiếu dữ liệu, 0 câu có khái niệm chưa khai báo.

Cách chấm: câu trả lời được khi mọi lớp / quan hệ nó dùng đều có trong TBox và có dữ liệu trong đồ thị (lớp sản phẩm tính bằng số ProductHolding; thuộc tính giá trị tính cả khoá trong `attributes`). Câu giai đoạn 1 hỏi về từ vựng nên chỉ cần TBox. Đây là điều kiện CẦN: có dữ liệu chưa chắc câu trả lời đúng, phần đúng / sai đo ở đánh giá agent (docs/AI-AGENT.md).

| Câu | Câu hỏi | Mục đích | Kết quả | Thiếu |
|---|---|---|---|---|
| CQ1 | Khách X đang giữ những sản phẩm nào tại ngày D? | M, A | trả lời được |  |
| CQ2 | Bao nhiêu khách giữ sản phẩm tín dụng (mọi loại thẻ, khoản vay) ở vùng R? | A | trả lời được |  |
| CQ3 | Sau khi có thẻ classic, khách thường mua sản phẩm gì tiếp trong 3 tháng? | M | thiếu dữ liệu | `fin:frequentlyFollowedBy` |
| CQ4 | Vì sao hệ thống gợi ý Khoản vay cho khách X? | M, A | trả lời được |  |
| CQ5 | Tiền gửi có kỳ hạn ở Bank Marketing và ở Santander có phải cùng một sản phẩm? | M, A | trả lời bằng TBox |  |
| CQ6 | Ai được uỷ quyền giao dịch trên tài khoản của khách X? | A | trả lời được |  |
| CQ7 | Khách X chi tiêu bằng thẻ chủ yếu ở nhóm merchant nào? | A, M | thiếu dữ liệu | `fin:spendsAt`, `fin:MerchantCategory` |
| CQ8 | Khách X có khả năng trùng với đối tượng bị cấm vận nào, độ tin cậy bao nhiêu? | A | trả lời được |  |
| CQ9 | Tài khoản Y có tham gia vụ rửa tiền kiểu FAN-OUT nào không? | A | trả lời được |  |
| CQ10 | Pháp nhân sở hữu tài khoản Y còn có những tài khoản nào, ở ngân hàng nào? | A | trả lời được |  |
| CQ11 | Dữ liệu về lớp Khoản vay đến từ bảng nguồn nào, cập nhật lần cuối khi nào? | A | thiếu dữ liệu | `fin:Dataset`, `fin:derivedFrom` |
| CQ12 | Tỉ lệ đăng ký tiền gửi có kỳ hạn theo nghề nghiệp? | A | trả lời được |  |
| CQ13 | Khách X là cá nhân hay tổ chức, năm sinh, giới tính? | A, M | trả lời được |  |
| CQ14 | Khoản vay nào của khách X đang quá hạn? | A, M | trả lời được |  |
| CQ15 | Những sản phẩm nào thuộc nhóm thanh toán? | A | trả lời bằng TBox |  |
| CQ16 | Mã Santander ind_tjcr_fin_ult1 là sản phẩm gì? | A, M | trả lời bằng TBox |  |
| CQ17 | Tài khoản Y chuyển tiền tới những tài khoản nào, tổng bao nhiêu? | A | trả lời được |  |
| CQ18 | Sản phẩm ẩn danh của MBD có học chéo được với các bộ khác không? | M | trả lời bằng TBox |  |
| CQ19 | Gợi ý cho khách X được sinh bởi phiên bản model nào, lúc nào? | A | trả lời được |  |
| CQ20 | Quận huyện D thuộc vùng nào, quốc gia nào? | A | trả lời được |  |

## Chi tiết khái niệm

| Câu | Khái niệm | Loại | Số bản ghi | Đếm ở |
|---|---|---|---:|---|
| CQ1 | `fin:Customer` | lớp | 198,723 | node |
| CQ1 | `fin:ProductHolding` | lớp | 46,572 | node |
| CQ1 | `fin:hasHolding` | quan hệ | 46,572 | cạnh |
| CQ1 | `fin:ofProduct` | quan hệ | 46,572 | cạnh |
| CQ1 | `fin:Product` | lớp | 46,572 | ProductHolding → ofProduct |
| CQ2 | `fin:CreditProduct` | lớp | 6,428 | ProductHolding → ofProduct |
| CQ2 | `fin:Location` | lớp | 172 | node |
| CQ2 | `fin:locatedIn` | quan hệ | 22,462 | cạnh |
| CQ2 | `fin:partOf` | quan hệ | 170 | cạnh |
| CQ2 | `fin:Region` | lớp | 16 | node |
| CQ3 | `fin:ClassicCard` | lớp | 2,728 | ProductHolding → ofProduct |
| CQ3 | `fin:frequentlyFollowedBy` | quan hệ | 0 | cạnh |
| CQ3 | `fin:ProductHolding` | lớp | 46,572 | node |
| CQ4 | `fin:Recommendation` | lớp | 9,781 | node |
| CQ4 | `fin:recommends` | quan hệ | 9,781 | cạnh |
| CQ4 | `fin:forCustomer` | quan hệ | 9,781 | cạnh |
| CQ4 | `fin:hasReason` | quan hệ | 14,979 | cạnh |
| CQ4 | `fin:Reason` | lớp | 14,979 | node |
| CQ4 | `fin:supportedBy` | quan hệ | 3,596 | cạnh |
| CQ4 | `fin:EligibilityRule` | lớp | 4 | cá thể trong TBox |
| CQ4 | `fin:Loan` | lớp | 2,215 | ProductHolding → ofProduct |
| CQ4 | `fin:frequentlyFollowedBy` (tuỳ chọn) | quan hệ | 0 | cạnh |
| CQ5 | `fin:TermDeposit` | lớp | 9,929 | ProductHolding → ofProduct |
| CQ5 | `fin:ShortTermDeposit` | lớp | 0 | ProductHolding → ofProduct |
| CQ6 | `fin:isAuthorizedOn` | quan hệ | 1,738 | cạnh |
| CQ6 | `fin:holdsAccount` | quan hệ | 10,362 | cạnh |
| CQ6 | `fin:Account` | lớp | 2,263,609 | node |
| CQ7 | `fin:spendsAt` | quan hệ | 0 | cạnh |
| CQ7 | `fin:MerchantCategory` | lớp | 0 | node |
| CQ8 | `fin:SanctionedEntity` | lớp | 66,435 | node |
| CQ8 | `fin:sameAs` | quan hệ | 5,369 | cạnh |
| CQ8 | `fin:isDirectlyOwnedBy` | quan hệ | 4,081 | cạnh |
| CQ9 | `fin:LaunderingAttempt` | lớp | 2,756 | node |
| CQ9 | `fin:involvedIn` | quan hệ | 26,424 | cạnh |
| CQ9 | `fin:hasTypology` | quan hệ | 2,756 | cạnh |
| CQ9 | `fin:Typology` | lớp | 8 | node |
| CQ9 | `fin:transfersTo` | quan hệ | 3,747,741 | cạnh |
| CQ10 | `fin:isHeldBy` | quan hệ | 2,087,786 | cạnh |
| CQ10 | `fin:atBank` | quan hệ | 2,253,247 | cạnh |
| CQ10 | `fin:Bank` | lớp | 122,359 | node |
| CQ10 | `fin:Party` | lớp | 1,398,498 | node |
| CQ11 | `fin:Dataset` | lớp | 0 | node |
| CQ11 | `fin:derivedFrom` | quan hệ | 0 | cạnh |
| CQ11 | `fin:Loan` | lớp | 2,215 | ProductHolding → ofProduct |
| CQ12 | `fin:TermDeposit` | lớp | 9,929 | ProductHolding → ofProduct |
| CQ12 | `fin:occupation` | thuộc tính | 85,781 | cạnh |
| CQ12 | `fin:Customer` | lớp | 198,723 | node |
| CQ13 | `fin:Person` | lớp | 141,217 | node |
| CQ13 | `fin:Organization` | lớp | 251,925 | node |
| CQ13 | `fin:birthYear` | thuộc tính | 12,100 | attributes.birth_year |
| CQ13 | `fin:gender` | thuộc tính | 12,100 | attributes.gender |
| CQ14 | `fin:Loan` | lớp | 2,215 | ProductHolding → ofProduct |
| CQ14 | `fin:holdingStatus` | thuộc tính | 2,215 | cạnh |
| CQ14 | `fin:viaAccount` | quan hệ | 24,573 | cạnh |
| CQ15 | `fin:PaymentService` | lớp | 6,740 | ProductHolding → ofProduct |
| CQ15 | `fin:RecurringPayment` | lớp | 6,740 | ProductHolding → ofProduct |
| CQ15 | `fin:PensionReceipt` | lớp | 0 | ProductHolding → ofProduct |
| CQ16 | `fin:CreditCard` | lớp | 4,213 | ProductHolding → ofProduct |
| CQ17 | `fin:transfersTo` | quan hệ | 3,747,741 | cạnh |
| CQ17 | `fin:amount` | thuộc tính | 2,215 | cạnh |
| CQ17 | `fin:Account` | lớp | 2,263,609 | node |
| CQ18 | `fin:AnonymousProduct` | lớp | 12,070 | ProductHolding → ofProduct |
| CQ18 | `fin:AnonymousProduct_1` | lớp | 4,902 | ProductHolding → ofProduct |
| CQ19 | `fin:Recommendation` | lớp | 9,781 | node |
| CQ19 | `fin:modelVersion` | thuộc tính | 9,781 | cạnh |
| CQ19 | `fin:score` | thuộc tính | 9,781 | cạnh |
| CQ20 | `fin:District` | lớp | 154 | node |
| CQ20 | `fin:Region` | lớp | 16 | node |
| CQ20 | `fin:Country` | lớp | 2 | node |
| CQ20 | `fin:partOf` | quan hệ | 170 | cạnh |
