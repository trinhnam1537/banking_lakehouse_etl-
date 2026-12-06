---
name: feature
description: Chạy workflow planner -> dev -> reviewer (lặp tới APPROVE, tối đa 3 vòng) cho một yêu cầu thay đổi FinGraph, có hai cổng duyệt của người (sau plan, trước PR). Dùng khi người gõ /feature "<yêu cầu>" hoặc nhờ làm một tính năng/sửa lỗi theo quy trình đầy đủ.
argument-hint: "<yêu cầu thay đổi>" [--no-gate1] [--test] [--resume <task-id>]
---

# /feature: điều phối planner → dev → reviewer

Phiên chính là **người điều phối**. Subagent không gọi được subagent khác, nên mọi bước chuyển do phiên chính làm.
Các agent trao đổi **qua file** trong thư mục công việc, không qua nội dung chat. Phiên chính chỉ đọc dòng trạng thái
và dòng `VERDICT`, không dán lại plan/diff vào lời gọi (đỡ token, tránh sai lệch).

Thiết kế đầy đủ: `docs/AGENT-WORKFLOW.md`. Hợp đồng hệ thống: `.claude/context/system-map.md`.

## Tham số

- `$ARGUMENTS`: yêu cầu bằng lời. Có thể kèm cờ:
  - `--no-gate1`: bỏ cổng duyệt plan (chỉ cho việc nhỏ, rủi ro thấp).
  - `--test`: sau APPROVE, gọi tester với `SCOPE=branch:<nhánh>`.
  - `--resume <task-id>`: tiếp tục task dở từ `state.json`.

## Bước 0. Khởi tạo

1. `task-id` = `YYYYMMDD-<slug-ngắn-không-dấu>`. `WORK_DIR` = `.agent-work/<task-id>/` (đã gitignore).
2. Ghi `WORK_DIR/request.md`: yêu cầu nguyên văn + ngữ cảnh người đã nói trong hội thoại (file đang mở, ràng buộc).
3. Ghi `WORK_DIR/state.json`:
   ```json
   {"task_id": "...", "branch": "feat/<slug>", "worktree": null, "phase": "plan",
    "round": 0, "max_rounds": 3, "gate1": true, "history": []}
   ```
   Mỗi bước sau đều cập nhật `phase`, `round`, và thêm một dòng vào `history` (thời điểm, agent, kết quả một dòng).
4. Kiểm `git status` thư mục chính. Có thay đổi chưa commit hoặc đang ở nhánh của phiên khác thì đặt
   `worktree = ../wt-<task-id>` để dev tạo worktree, **không** đụng thư mục chính.

## Bước 1. Plan

Gọi subagent `planner` với lời nhắn ngắn:

> WORK_DIR=<...>. Đọc request.md và lập plan.md theo khuôn trong định nghĩa agent của bạn.

- `PLAN BLOCKED`: hỏi người các câu ở mục 10 của plan (dùng câu hỏi lựa chọn nếu được), ghi câu trả lời vào
  `request.md`, gọi lại planner.
- `PLAN READY`:
  - **Cổng 1** (mặc định bật): tóm tắt plan cho người trong ≤ 10 dòng: mục tiêu, việc D1..Dn, tác động đồ thị
    (uid đổi? TBox version?), việc của người, rủi ro. Kèm đường dẫn plan.md. Chờ người: duyệt / sửa / huỷ.
    Người sửa thì ghi ý kiến vào `request.md` và gọi lại planner (vòng plan mới).
  - Cổng 1 tắt nhưng plan có **uid đổi**, **TBox đổi major**, hoặc **việc của người là terraform apply**: vẫn dừng hỏi.

## Bước 2. Dev

`round += 1`. Gọi subagent `dev`:

> WORK_DIR=<...>, BRANCH=<...>, WORKTREE=<... hoặc 'không'>, ROUND=<n>. Làm theo plan.md
> (và review-<n-1>.md nếu có). Ghi dev-notes.md.

- `DEV BLOCKED`: nếu lý do là plan sai thì chuyển sang REPLAN (bước 4); nếu cần người (credential, quyết định) thì hỏi người.
- `DEV DONE <branch>@<sha>`: sang bước 3.

## Bước 3. Review

Gọi subagent `reviewer`:

> WORK_DIR=<...>, BRANCH=<...>, WORKTREE=<...>, ROUND=<n>. Review theo checklist, ghi review-<n>.md.

Đọc **dòng đầu** của `review-<n>.md` (không suy từ chữ khác):

| Verdict | Việc tiếp |
|---|---|
| `VERDICT: APPROVE` | Bước 5 |
| `VERDICT: CHANGES` và `round < max_rounds` | Bước 2 (dev sửa theo review) |
| `VERDICT: REPLAN` và `round < max_rounds` | Bước 4 |
| Bất kỳ, `round == max_rounds` | **Dừng**, báo người: lỗi chặn còn lại (bảng trong review), đề xuất: thêm vòng / sửa tay / huỷ |

Dòng verdict sai định dạng: gọi lại reviewer một lần, yêu cầu đúng khuôn; lần hai vẫn sai thì dừng và báo người.

## Bước 4. Replan

Gọi `planner` với `WORK_DIR`, kèm ghi chú "REPLAN theo review-<n>.md". Plan mới đổi thiết kế (không chỉ chữ) thì
qua **Cổng 1** lại. Sau đó về bước 2.

## Bước 5. Sau APPROVE

1. Có `--test`, hoặc plan mục 7 yêu cầu test hệ thống: dùng skill `test-system` với `SCOPE=branch:<nhánh>`,
   `MODE=offline`. Tester báo lỗi S1/S2 do thay đổi này gây ra thì coi như review CHANGES: về bước 2 (vẫn tính vòng).
2. **Cổng 2**: báo người trong ≤ 12 dòng:
   - nhánh, số commit, `pytest` kết quả (lấy từ review cuối);
   - tóm tắt thay đổi và tác động đồ thị;
   - góp ý "Không chặn" còn lại;
   - **việc của người** (terraform apply, duyệt mapping/same_as, bật lịch, chạy live_dev).
   Hỏi: mở PR? Người đồng ý thì tạo PR từ nhánh vào `main` (template PR nếu repo có), mô tả lấy từ plan + review
   cuối, kết thúc bằng dòng attribution theo cấu hình phiên. **Không merge.**
3. Cập nhật `state.json` `phase = "done"`.

## Quy tắc điều phối

- Mỗi lời gọi subagent chỉ chứa: vai, `WORK_DIR`, nhánh, vòng, và một câu nhiệm vụ. Mọi thứ khác agent tự đọc từ file.
- Không tự sửa mã thay dev, không tự đổi verdict thay reviewer. Phiên chính chỉ điều phối và nói chuyện với người.
- Giữa các bước, báo người một dòng tiến độ (ví dụ `Vòng 2: reviewer trả CHANGES (2 lỗi chặn), dev đang sửa`).
- Người ngắt giữa chừng: `state.json` đủ để `--resume`.
- Song song: không chạy hai `/feature` trên cùng một nhánh. Hai task khác nhau thì mỗi task một worktree.
