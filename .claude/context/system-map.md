# Bản đồ hệ thống FinGraph cho agent (planner, dev, reviewer, tester)

Mọi agent đọc file này **trước tiên**. Nó cho biết hệ thống có gì, đâu là hợp đồng không được phá, lệnh nào chạy được,
và lệnh nào cấm. Chi tiết nằm trong `docs/`. File này chỉ dẫn đường, không thay tài liệu gốc.

**Trọng tâm của hệ thống là tầng ontology / knowledge graph.** Lakehouse tồn tại để nuôi đồ thị. Hệ gợi ý và AI agent
đều đọc từ đồ thị. Thay đổi nào chạm tới dữ liệu thì hỏi trước tiên: **đồ thị có còn đúng không?**

---

## 1. Hai repo

| Repo (thư mục cạnh nhau) | Vai | Ai sửa |
|---|---|---|
| `banking_lakehouse_etl` (repo này) | Logic: framework sourcing/silver, entry YAML, transform Spark, ontology, recsys, agent, portal, test | dev |
| `Hai_nam_graduation_project` (GitHub `lakehouse_ontology_project`) | Hạ tầng Terraform: Glue job theo profile, Lambda, Step Functions, IAM, Lake Formation, Neptune | dev **chỉ sửa file**; `terraform apply` là việc của người |

Hợp đồng giữa hai repo: SSM `/fingraph/<env>/platform/*`, khoá S3 `_ops/etl/bootstrap/glue_bootstrap.py` và
`_ops/etl/releases/<sha>/etl.zip`, tên profile Glue (`src-shell`, `src-spark`, `src-vpc`, `slv-spark`, `edge`).
Đổi một trong các tên này thì phải sửa **cả hai repo** và ghi vào `docs/SETUP-LOG.md` của repo hạ tầng.

## 2. Luồng dữ liệu

```
nguồn (JDBC MariaDB/Postgres, API, file S3, Kafka/Redpanda)
  │  sourcing_etl/sources/<nguồn>/<entry>.yml        framework: sourcing/ (readers, state, writer)
  ▼  Lambda trigger {"job_id"} hoặc lịch EventBridge (schedule-sync) ─▶ SFN job-runner (khoá LOCK theo entry)
landing/  NDJSON.gz theo dataset (target.dataset)
  │  silver_etl/entries/<nguồn>/<entry>.yml          framework: silver/ (extract, transform, writers simple|scd2|scd4a)
  ▼
silver_<nguồn>.<bảng>   Iceberg; cột kỹ thuật ds_key, ds_hash, ds_valid_from/to, ds_is_current (SCD2: [from, to), mở = 9999-12-31)
  │  transforms/gold/*.py                             gold: berka_product_event, reco_topk*, ...
  ▼
track_a_gold.*
  │  transforms/onto/*  (--TRANSFORM onto.load_schema | onto.build_graph | onto.resolve | onto.derive | export_neptune)
  ▼
track_a_onto.{class, property, subclass, entity, triple, same_as, same_as_review, closure, product_transition, ...}
  │                                                   jobs/glue/onto_closure.py (bao đóng bắc cầu)
  ├─▶ Neptune (vùng điều tra AML, bật theo phiên)     transforms/onto/export_neptune.py
  ├─▶ recsys/v2 (đặc trưng đồ thị, gợi ý -> fin:Recommendation)
  └─▶ agent/ (9 tool, grounding bằng uid / triple_id, persona Lake Formation)
```

## 3. Tầng ontology / KG: hợp đồng cốt lõi

Tài liệu: `docs/ONTOLOGY.md` (thiết kế), `docs/ONTOLOGY-BUILD.md` (bước O0–O13), `docs/KG-ONTOLOGY-THEORY.md` (lý thuyết),
`docs/onto-acceptance.md` (nghiệm thu dữ liệu thật), `docs/NEPTUNE*.md`.

| Thành phần | File | Ghi chú |
|---|---|---|
| TBox (OWL 2, Turtle) | `ontology/fingraph.ttl`, `ontology/alignment/fibo.ttl` | Biên dịch ra JSON cho Glue: `python -m transforms.onto.tbox` (test so JSON ↔ TTL) |
| Ràng buộc dữ liệu | `ontology/shapes/fingraph.shacl.ttl`, `eligibility.shacl.ttl` | pyshacl trong pytest |
| Câu hỏi năng lực | `ontology/competency_questions.yml` (20 câu) | Mọi `concepts` phải có trong TBox |
| Mapping nguồn → ontology | `transforms/onto/mappings/<nguồn>.yml` → `mappings.json` | Người duyệt (`reviewed_by`). Sửa YAML phải biên dịch lại JSON (`python -m transforms.onto.mapping`) |
| Định danh | `transforms/onto/ids.py` | `uid = sha256(class|source_system|natural_key)[:32]`, `natural_key = "k1=v1|k2=v2"`. `triple_id` là thứ agent trích dẫn |
| Dựng đồ thị | `transforms/onto/build_graph.py` | `check_invariants` chặn ghi khi: cạnh mồ côi, predicate chưa khai, lệch `expect_rows` |
| Hợp nhất | `transforms/onto/resolve.py` | `same_as` (uid_a < uid_b, confidence ≥ 0.9); ứng viên 0.6–0.9 vào `same_as_review` (người duyệt). Không bao giờ gộp cứng hai uid |
| Suy diễn tính sẵn | `transforms/onto/derive.py`, `jobs/glue/onto_closure.py` | closure (≤ MAX_DEPTH 6, không chu trình), `product_transition` **chỉ trên khoảng train** (chống rò rỉ) |

**Bất biến không được phá** (vi phạm là reviewer trả CHANGES, tester báo lỗi nghiêm trọng):

1. **Ontology là hợp đồng.** Predicate/lớp mới phải khai trong `fingraph.ttl` trước, kèm nhãn vi/en, định nghĩa, miền/đích. Không ghi cạnh ngoài mapping.
2. **uid ổn định.** Không đổi công thức `ids.py`, không đổi thứ tự/tên cột khoá trong mapping của node đã có. Đổi là mọi uid đổi: trích dẫn cũ của agent, gợi ý, Neptune đều gãy.
3. **Bitemporal.** Mọi cạnh có `valid_from`. Nếu không thì predicate phải nằm trong `mapping.TIMELESS` kèm lý do. Không `valid_from` ở tương lai, không `valid_to < valid_from`.
4. **Đồ thị lưu cấu trúc, lakehouse lưu khối lượng.** Không đưa từng giao dịch vào `triple`; chỉ cạnh gộp (`transfersTo` theo tháng).
5. **Không PII trên nhãn / thuộc tính đồ thị.** Họ tên, ngày sinh, số giấy tờ ở silver, bị Lake Formation che theo persona.
6. **Hai vũ trụ id không nối khi không có khoá chung** (IBM AML ↔ Berka: không). Cặp được phép: `scripts/onto_acceptance.py::ALLOWED_SAMEAS`.
7. **Suy diễn nằm ngoài LLM.** Agent đọc bảng tính sẵn, không tự suy bắc cầu. Cạnh suy diễn có `is_inferred = true`, `mapping_id`, `source_key` truy ngược được.
8. **berka.yml và corebank.yml cùng cấu trúc** (trừ mục `recommendation*`, `reason*`).
9. **Sản phẩm trên đồ thị = `track_a_gold.berka_product_event`** (một sự thật cho đồ thị và pre-train).

## 4. Các tầng khác: hợp đồng chính

| Tầng | Hợp đồng | Tài liệu |
|---|---|---|
| Sourcing | Liệt kê cột tường minh (không `SELECT *`); bí mật ở Secrets Manager; `schedule.enabled` quyết lịch; CDC theo `cdc.mode` | `docs/SOURCING-ARCHITECTURE.md`, `docs/sourcing/` |
| Silver | `technical.keys` + `quality` (not_null, duplicate_keys, min_rows, max_cast_error_ratio); SCD2 một bản hiện hành mỗi khoá, không chồng thời gian; `rebuild_from` để nạp lại | `docs/SILVER-ARCHITECTURE.md` |
| Orchestrator | Event `{"job_id", action: run|validate|status, dry_run, force, overrides, chain, data_date, rebuild_from, manifest}`; khoá entry `lease_until = timeout + 10 phút`; mỗi run ghim `--ETL_RELEASE=<sha>` | `orchestrator/trigger.py`, `orchestrator/job_types.py` |
| Deploy | Code lên trước, cấu hình sau (code mới đọc được cấu hình cũ); entry bị xoá → `config-sync` đặt `enabled=false`; rollback = deploy SHA cũ | `README.md`, `deploy/` |
| Recsys | Gợi ý tính theo lô vào gold; không gợi ý sản phẩm khách đang giữ (`eligibility.shacl.ttl`); chia train/valid/test theo thời gian | `docs/RECSYS-V2.md` |
| Agent | Câu trả lời phải trích `uid`/`triple_id` (grounding); persona analyst không đọc cột PII | `docs/AI-AGENT.md` |
| Phân quyền | Lake Formation: lọc dòng khách (`client_2` chỉ thấy dòng của mình, kể cả `reco_topk_berka`), che cột PII với analyst | repo hạ tầng `modules/governance` |

## 5. Lệnh

| Việc | Lệnh | Tốn tiền? |
|---|---|---|
| Toàn bộ test offline (như CI) | `python -m pytest -q -m "not live_dev"` | Không |
| Test một tầng | `python -m pytest tests/ontology tests/transforms -q` | Không (Spark local, tự bỏ qua nếu thiếu Java) |
| Test hệ thống offline | `python -m pytest tests/system -m offline -v` | Không |
| Test hệ thống trên dev | `$env:FINGRAPH_LIVE_DEV="1"; python -m pytest tests/system -m live_dev -v` | Athena, vài cent; cần MFA |
| Biên dịch TBox / mapping | `python -m transforms.onto.tbox`, `python -m transforms.onto.mapping` | Không |
| Chạy một entry trên stack local | `python -m local.run_entry <entry>` (cần `local/docker-compose.yml`) | Không |
| Thông luồng nguồn → silver local | `python -m local.run_flow ...` (cần Java 17/21 + pyspark 3.5) | Không |
| Nghiệm thu đồ thị trên dev | `python scripts/onto_acceptance.py` | Athena, vài cent; cần MFA |
| Kiểm cấu hình trigger, không chạy job | Lambda trigger với `"action": "validate"` hoặc `"dry_run": true` | Không đáng kể |

Python: dùng `.venv\Scripts\python.exe` nếu có. Trên Windows, đặt `PYTHONIOENCODING=utf-8` khi in tiếng Việt.

## 6. Cấm và giới hạn

- **Không** `terraform apply`/`destroy`, không gọi AWS ghi dữ liệu, không chạy gì trên **prd**. Thay đổi hạ tầng chỉ ở mức sửa file + `terraform plan` do người chạy.
- **Không** commit/push lên `main`, không force-push, không `--no-verify`, không `git add -A` trong thư mục có việc dở của phiên khác (dùng git worktree riêng).
- **Không** bật công tắc tốn tiền: `enable_streaming`, `enable_nat_gateway`, `neptune_enabled`, `schedule.enabled: true` cho entry mới chưa xem dữ liệu. Neptune bật thì phải tắt cuối phiên (`scripts\neptune-session.ps1 stop`, repo hạ tầng).
- **Không** gọi model Bedrock / Claude API (eval agent) trừ khi người yêu cầu; lệnh `agent.eval.run` không có `--yes` thì không tốn tiền.
- **Không** đưa bí mật, `.env`, `.claude/settings.local.json` vào commit.

## 7. Quy ước làm việc (từ người dùng)

- `git pull` main trước khi tạo nhánh; làm trên nhánh riêng (worktree riêng nếu thư mục chính đang có việc của phiên khác).
- Đang code thì commit + push định kỳ (khoảng 5 phút) lên nhánh có upstream, để phiên khác thấy và tránh xung đột.
- Mọi thay đổi hạ tầng ghi vào `docs/SETUP-LOG.md` (repo hạ tầng) kèm cách chạy lại.
- Tài liệu và comment bằng tiếng Việt, theo giọng các file `docs/` hiện có; tên test dạng `test_<ma>_<mo_ta_khong_dau>`.
