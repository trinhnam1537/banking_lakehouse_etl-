---
name: test-system
description: Giao cho agent tester (senior data QA) đọc hệ thống FinGraph theo phạm vi, thiết kế test case (tự động/thủ công, tham số, đối soát count, idempotency, SCD2, KG, phân quyền), viết test vào tests/system, chạy và báo cáo lỗi. Dùng khi người gõ /test-system <phạm vi> hoặc nhờ kiểm thử hệ thống/dữ liệu.
argument-hint: <all|berka|corebank|aml|ontology|silver|orchestrator|recsys|security|branch:<nhánh>> [live-dev]
---

# /test-system: kiểm thử hệ thống bằng agent tester

## Tham số

`$ARGUMENTS` = `SCOPE` và tuỳ chọn `live-dev`. Không có SCOPE thì hỏi người, gợi ý `ontology` (trọng tâm hệ thống).

## Bước 1. Chuẩn bị

1. `OUT_DIR` = `.agent-work/test-<YYYYMMDD>-<scope>/`.
2. Nhánh làm việc cho test mới:
   - `SCOPE = branch:<nhánh>`: làm trên chính nhánh đó (worktree của nó nếu có).
   - Ngược lại: nhánh `test/<scope>-<YYYYMMDD>` tạo từ `origin/main`, trong worktree riêng `../wt-test-<scope>` nếu thư
     mục chính đang bận (theo quy ước pull main trước, push định kỳ).
3. `live-dev`:
   - Nhắc người: cần phiên MFA (`. .\docs\iam\assume-all.ps1` ở repo hạ tầng), chỉ đọc trên dev, chi phí Athena
     khoảng vài cent. **Chờ người xác nhận** trước khi gọi tester ở chế độ này.
   - Nếu SCOPE chạm Neptune: nhắc rằng Neptune phải đang bật và **phải tắt sau** (`scripts\neptune-session.ps1 stop`).

## Bước 2. Gọi subagent `tester`

> SCOPE=<...>, MODE=<offline|live-dev>, OUT_DIR=<...>, BRANCH=<...>, WORKTREE=<...>.
> Làm đủ 4 bước trong định nghĩa agent; viết case vào docs/TEST-CASES.md và test vào tests/system.

## Bước 3. Nhận kết quả

Tester trả `TEST DONE <đạt>/<tổng> bugs=<n> <report>`. Đọc `report.md`, báo người trong ≤ 12 dòng:
- số case mới (tự động / thủ công), kết quả chạy;
- lỗi S1/S2: một dòng mỗi lỗi, kèm bằng chứng số liệu;
- case thủ công cần người chạy;
- nhánh chứa test mới, đề xuất mở PR.

Có lỗi S1/S2 thì đề xuất: `/feature "Sửa BUG-<id>: ..."` (dev sửa, test `xfail(strict=True)` sẽ tự thành XPASS → bỏ
đánh dấu xfail trong cùng PR sửa lỗi).

## Ranh giới

- Tester không sửa mã sản phẩm. Phiên chính cũng không sửa thay.
- Không gọi Lambda trigger ở chế độ `run`, không ghi AWS, không chạy trên prd.
- Tham khảo kỹ thuật: `reference/test-design.md` (tester đọc file này ở bước 1).
