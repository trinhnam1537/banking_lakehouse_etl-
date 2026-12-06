# Quy trình phát triển bằng agent: planner, dev, reviewer, tester

Tài liệu này mô tả bộ 4 subagent Claude Code dùng để phát triển và kiểm thử FinGraph, cách chúng phối hợp, và lý do
thiết kế. Định nghĩa agent nằm trong `.claude/agents/`, điều phối trong `.claude/skills/`, bản đồ hệ thống dùng chung
ở `.claude/context/system-map.md`.

## 1. Thành phần

| Thành phần | File | Vai |
|---|---|---|
| Bản đồ hệ thống | `.claude/context/system-map.md` | Mọi agent đọc trước: luồng dữ liệu, **bất biến ontology/KG**, hợp đồng giữa các tầng, lệnh, điều cấm |
| planner | `.claude/agents/planner.md` | Kiến trúc sư dữ liệu/ontology: yêu cầu → `plan.md` có trích dẫn mã, phân tích tác động lên đồ thị, tiêu chí nghiệm thu |
| dev | `.claude/agents/dev.md` | Kỹ sư dữ liệu: làm theo plan, unit test, commit nhỏ, push định kỳ, `dev-notes.md` |
| reviewer | `.claude/agents/reviewer.md` | Senior DE kiêm người giữ ontology: tự lấy diff, tự chạy test, chấm checklist A–F, `VERDICT: APPROVE/CHANGES/REPLAN` |
| tester | `.claude/agents/tester.md` | Senior data QA: đọc hệ thống, thiết kế case (TRG, PAR, CNT, IDM, SCD, DQ, KG, ANM, SEC, REC), viết test `tests/system`, báo cáo lỗi |
| `/feature` | `.claude/skills/feature/SKILL.md` | Điều phối planner → dev → reviewer, hai cổng duyệt của người |
| `/test-system` | `.claude/skills/test-system/SKILL.md` + `reference/test-design.md` | Chạy tester theo phạm vi, chế độ offline hoặc live-dev |
| Catalog case | `docs/TEST-CASES.md` | Danh mục case xuyên tầng (người duyệt qua PR) |
| Test hệ thống | `tests/system/` | Marker `offline` (CI) và `live_dev` (SQL chỉ đọc trên dev, bật bằng biến môi trường) |

## 2. Luồng `/feature`

```
 Người ──/feature "<yêu cầu>"──▶ PHIÊN CHÍNH (điều phối; .agent-work/<task-id>/state.json)
                                  │
   ┌──────────────────────────────┘
   ▼
 planner ─▶ plan.md ──▶ ⛔ Cổng 1: người duyệt plan
   ▼
 dev ─▶ nhánh feat/<slug> (worktree riêng nếu thư mục chính bận) ─▶ dev-notes.md
   ▼
 reviewer ─▶ review-N.md, dòng đầu = VERDICT
   ├─ CHANGES ─▶ dev (vòng N+1)
   ├─ REPLAN  ─▶ planner ─▶ (Cổng 1 nếu thiết kế đổi) ─▶ dev
   ├─ vòng 3 vẫn chưa APPROVE ─▶ dừng, hỏi người
   └─ APPROVE ─▶ (tuỳ chọn --test: tester trên nhánh) ─▶ ⛔ Cổng 2: người duyệt ─▶ mở PR (không merge)
```

File trao tay trong `.agent-work/<task-id>/` (gitignore): `request.md`, `plan.md`, `dev-notes.md`, `review-N.md`,
`state.json`.

## 3. Vì sao thiết kế như vậy

| Quyết định | Lý do |
|---|---|
| Phiên chính điều phối, agent không gọi nhau | Subagent của Claude Code không gọi được subagent khác. Điều phối tập trung cũng dễ dừng, dễ resume, dễ kiểm |
| Trao tay qua file, không qua chat | Agent nào cũng đọc bản gốc (plan, diff thật), không đọc bản tóm tắt qua tay người khác; tốn ít token; có dấu vết để kiểm toán |
| Verdict máy đọc ở dòng đầu | Rẽ nhánh xác định, không phụ thuộc diễn giải văn bản |
| Reviewer tự lấy diff và tự chạy test | Không tin `dev-notes`; tách bạch người làm và người chấm |
| Tối đa 3 vòng | Chặn vòng lặp tốn kém khi agent không hội tụ; vấn đề lúc đó thường cần người quyết |
| Hai cổng người | Cổng 1 chặn làm sai hướng (đắt nhất); cổng 2 giữ quyền mở PR/merge ở người. Plan đổi uid, đổi TBox major, hay cần `terraform apply` thì luôn dừng hỏi |
| Model: planner/reviewer opus, dev/tester sonnet | Lập kế hoạch và chấm cần suy luận sâu và ít lượt; dev/tester nhiều lượt, cần nhanh và rẻ. Đổi trong frontmatter nếu gói Claude Code bị giới hạn |
| Ontology/KG là trọng tâm | Mọi lỗi dữ liệu cuối cùng lộ ra ở đồ thị: agent trích sai, gợi ý sai. Planner bắt buộc phân tích tác động lên đồ thị; reviewer có checklist B riêng (8 bất biến) |
| Tester không sửa mã sản phẩm | Giữ vai độc lập. Lỗi được ghi `xfail(strict=True)` + báo cáo, dev sửa qua `/feature` |
| `live_dev` tắt mặc định, chỉ SQL đọc trên dev | Không tốn tiền, không cần credential trong CI; không bao giờ chạm prd |

## 4. Cách dùng

```text
/feature "Thêm cạnh fin:hasCard cho thẻ Berka, đối soát với silver_berka.card"
/feature "Sửa BUG-3: holdsAccount lệch disp OWNER" --test
/feature --resume 20261206-has-card
/test-system ontology
/test-system berka live-dev          # cần phiên MFA: . .\docs\iam\assume-all.ps1 (repo hạ tầng)
/test-system branch:feat/has-card
```

Gọi trực tiếp một agent (không qua workflow) cũng được, ví dụ "dùng agent reviewer review nhánh X so với main".

## 5. Chi phí

Các agent chạy bằng gói Claude Code của người dùng, **không** qua Bedrock hay Claude API. Một vòng `/feature` cỡ
vừa gồm khoảng 1 lượt planner, 1–3 lượt dev và 1–3 lượt reviewer. Phần tốn tiền AWS duy nhất là `live_dev` (Athena,
vài cent mỗi lần chạy cả bộ). Tester không bật Neptune; nếu cần Neptune thì người bật và tắt.

## 6. Mở rộng

- Thêm bất biến mới cho đồ thị: thêm vào `system-map.md` mục 3, checklist B của reviewer, và một case KG trong
  `docs/TEST-CASES.md` kèm test.
- Thêm nguồn mới: không cần sửa agent. Test lineage (`tests/system/test_lineage_contract.py`) tự phủ nguồn mới qua YAML.
- Chạy định kỳ: có thể lên lịch `/test-system ontology live-dev` hằng tuần bằng skill `schedule` (cần credential trên máy chạy).
