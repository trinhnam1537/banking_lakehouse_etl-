# Tổng hợp nhiều lượt đánh giá agent

Agent ontology: 3 lượt (20261206-001849-r1.jsonl, 20261206-001849-r2.jsonl, 20261206-001849-r3.jsonl). Agent đối chứng: 3 lượt (20261206-002430-baseline-r1.jsonl, 20261206-002430-baseline-r2.jsonl, 20261206-002430-baseline-r3.jsonl). Sinh bởi `python -m agent.eval.aggregate`.

## 1. Độ chính xác theo lượt

| Agent | Lượt | Trên mọi câu chấm được | Trên câu chung |
|---|---|---:|---:|
| ontology | 20261206-001849-r1.jsonl | 100.0% | 100.0% |
| ontology | 20261206-001849-r2.jsonl | 100.0% | 100.0% |
| ontology | 20261206-001849-r3.jsonl | 100.0% | 100.0% |
| đối chứng | 20261206-002430-baseline-r1.jsonl | 33.3% | 33.3% |
| đối chứng | 20261206-002430-baseline-r2.jsonl | 33.3% | 33.3% |
| đối chứng | 20261206-002430-baseline-r3.jsonl | 33.3% | 33.3% |

| Agent | Trung bình (câu chung) | CI 95% theo lượt |
|---|---:|---|
| ontology | 100.0% | [100.0%; 100.0%] |
| đối chứng | 33.3% | [33.3%; 33.3%] |

## 2. So sánh ghép cặp trên cùng câu

6 câu chung. Ontology 100.0% vs đối chứng 33.3%: chênh lệch **+66.7%** (bootstrap theo câu, CI 95% [+33.3%; +100.0%]). McNemar trên kết quả đa số: chỉ ontology đạt 4 câu, chỉ đối chứng đạt 0 câu, p = 0.1336.

## 3. Theo nhóm câu và use case

| Nhóm | Số câu | Ontology | Đối chứng |
|---|---:|---:|---:|
| thong ke | 2 | 100% | 0% |
| tra cuu | 4 | 100% | 50% |
| use case A | 6 | 100% | 33% |

## 4. Câu không ổn định giữa các lượt (agent ontology)

không có

Câu trượt ở MỌI lượt (agent ontology): không có
