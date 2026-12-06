# Nghiệm thu dữ liệu đồ thị FinGraph (2026-12-06)

Sinh bởi `scripts/onto_acceptance.py` (persona data engineer, chỉ đọc). Kiểm tra mã nguồn và logic nằm ở `pytest tests/ontology tests/transforms` (96 test đạt ngày 11-19).

## Kết quả kiểm tra

| Mục | Kết quả | Bằng chứng |
|---|---|---|
| O7: entity/triple cùng một run_id | đạt | entity run_id ['jr_5b792d9958e8fd1bd96bedb5b99e299d71a1ebc94a59aaddab8f4d3743a6d013'], triple run_id ['jr_5b792d9958e8fd1bd96bedb5b99e299d71a1ebc94a59aaddab8f4d3743a6d013'] |
| O7: số node/cạnh theo lớp và predicate đã ghi | đạt | 3,399,192 node, 8,457,721 cạnh (bảng chi tiết bên dưới) |
| O6: mọi cạnh có valid_from, hoặc thuộc quy tắc cạnh không thời điểm (mapping.TIMELESS) | đạt | cạnh thiếu valid_from: 4,297,429 ở ['fin:atBank', 'fin:isHeldBy', 'fin:occupation', 'fin:ofProduct', 'fin:hasHolding', 'fin:sameAs', 'fin:isDirectlyOwnedBy', 'fin:involvedIn', 'fin:hasTypology', 'fin:partOf']; chưa khai quy tắc: không |
| O8: không có same_as giữa hai vũ trụ không có khoá chung | đạt | cặp nguồn: [('berka', 'corebank', 2704), ('corebank', 'berka', 2665)]; ngoài danh sách cho phép: [] |
| O8: same_as đã xác nhận đều có confidence >= 0.9 | đạt | confidence nhỏ nhất theo cặp: ['1.0', '1.0'] |
| O8: hàng đợi duyệt same_as_review có confidence trong [0.6, 0.9) | đạt | 19 ứng viên, confidence 0.6071428571428572..0.8 |
| O9: closure không chu trình, độ sâu <= MAX_DEPTH (6) | đạt | 5209 dòng, độ sâu lớn nhất 6, vòng về chính nó 0 |
| O9: mỗi cạnh suy diễn truy ngược được về luật (mapping_id) và cạnh gốc (source_key) | đạt | [('fin:sameAs', 5369, 'same_as.corebank_berka_client', 0)] |
| O5: sản phẩm Berka trên đồ thị khớp track_a_gold.berka_product_event (số khách theo sản phẩm) | đạt | (sản phẩm, gold, đồ thị): [('loan', 682, 682), ('card_classic', 659, 659), ('card_junior', 145, 145), ('card_gold', 88, 88), ('household', 3297, 3297), ('insurance', 510, 510)] |
| O7: dựng được hồ sơ 360 một khách chỉ bằng SQL trên entity + triple | đạt | Khách 2 (Berka): 5 dòng, loại ['holding', 'holdsAccount', 'locatedIn'] |
| O10: Recommendation có trong đồ thị | đạt | 9781 node fin:Recommendation |

## Số node theo lớp và nguồn (3,399,192)

| Lớp | Nguồn | Số node |
|---|---|---:|
| `fin:Account` | aml | 2,087,786 |
| `fin:Party` | aml | 668,138 |
| `fin:Account` | corebank | 163,659 |
| `fin:Bank` | aml | 122,333 |
| `fin:Customer` | mbd | 100,224 |
| `fin:Customer` | bank_marketing | 86,399 |
| `fin:Party` | opensanctions | 72,060 |
| `fin:Reason` | corebank | 14,979 |
| `fin:ProductHolding` | corebank | 14,692 |
| `fin:Account` | berka | 12,164 |
| `fin:ProductHolding` | mbd | 12,070 |
| `fin:ProductHolding` | bank_marketing | 9,929 |
| `fin:ProductHolding` | berka | 9,881 |
| `fin:Customer` | corebank | 6,731 |
| `fin:Recommendation` | corebank | 6,597 |
| `fin:Customer` | berka | 5,369 |
| `fin:Recommendation` | berka | 3,184 |
| `fin:LaunderingAttempt` | aml | 2,756 |
| `fin:District` | corebank | 77 |
| `fin:District` | berka | 77 |
| `fin:Bank` | berka | 13 |
| `fin:Bank` | corebank | 13 |
| `fin:Region` | berka | 8 |
| `fin:Typology` | ontology | 8 |
| `fin:Region` | corebank | 8 |
| `fin:GoldCard` | ontology | 1 |
| `fin:ShortTermDeposit` | ontology | 1 |
| `fin:Derivative` | ontology | 1 |
| `fin:RecurringPayment` | ontology | 1 |
| `fin:CreditCard` | ontology | 1 |
| `fin:ClassicCard` | ontology | 1 |
| `fin:AnonymousProduct_2` | ontology | 1 |
| `fin:PayrollAccount` | ontology | 1 |
| `fin:TaxPayment` | ontology | 1 |
| `fin:JuniorAccount` | ontology | 1 |
| `fin:DepositProduct` | ontology | 1 |
| `fin:AnonymousProduct_3` | ontology | 1 |
| `fin:JuniorCard` | ontology | 1 |
| `fin:AnonymousProduct` | ontology | 1 |
| `fin:InsuranceProduct` | ontology | 1 |
| `fin:PensionReceipt` | ontology | 1 |
| `fin:LongTermDeposit` | ontology | 1 |
| `fin:Country` | corebank | 1 |
| `fin:TermDeposit` | ontology | 1 |
| `fin:Country` | berka | 1 |
| `fin:Fund` | ontology | 1 |
| `fin:CurrentAccount` | ontology | 1 |
| `fin:MediumTermDeposit` | ontology | 1 |
| `fin:PaymentService` | ontology | 1 |
| `fin:EAccount` | ontology | 1 |
| `fin:PensionPlan` | ontology | 1 |
| `fin:Loan` | ontology | 1 |
| `fin:SavingsAccount` | ontology | 1 |
| `fin:AnonymousProduct_4` | ontology | 1 |
| `fin:CreditProduct` | ontology | 1 |
| `fin:PayrollService` | ontology | 1 |
| `fin:InvestmentProduct` | ontology | 1 |
| `fin:Securities` | ontology | 1 |
| `fin:AnonymousProduct_1` | ontology | 1 |
| `fin:Guarantee` | ontology | 1 |
| `fin:Product` | ontology | 1 |
| `fin:Mortgage` | ontology | 1 |

## Số cạnh theo predicate (8,457,721)

| Predicate | Suy diễn | Số cạnh |
|---|---|---:|
| `fin:transfersTo` | false | 3,747,741 |
| `fin:atBank` | false | 2,253,247 |
| `fin:isHeldBy` | false | 2,087,786 |
| `fin:occupation` | false | 85,781 |
| `fin:hasHolding` | false | 46,572 |
| `fin:ofProduct` | false | 46,572 |
| `fin:involvedIn` | false | 26,424 |
| `fin:viaAccount` | false | 24,573 |
| `fin:locatedIn` | false | 22,462 |
| `fin:reasonText` | false | 14,979 |
| `fin:hasReason` | false | 14,979 |
| `fin:reasonType` | false | 14,979 |
| `fin:holdsAccount` | false | 10,362 |
| `fin:recommends` | false | 9,781 |
| `fin:modelVersion` | false | 9,781 |
| `fin:forCustomer` | false | 9,781 |
| `fin:score` | false | 9,781 |
| `fin:sameAs` | true | 5,369 |
| `fin:isDirectlyOwnedBy` | false | 4,081 |
| `fin:supportedBy` | false | 3,596 |
| `fin:hasTypology` | false | 2,756 |
| `fin:holdingStatus` | false | 2,215 |
| `fin:amount` | false | 2,215 |
| `fin:isAuthorizedOn` | false | 1,738 |
| `fin:partOf` | false | 170 |
