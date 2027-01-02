# AI agent FinGraph: tài liệu khởi động

Tài liệu này hướng dẫn **bắt đầu xây AI agent** hỏi đáp trên knowledge graph FinGraph: làm gì, theo thứ tự nào,
vì sao, và kiểm gì thì coi là xong. Nó là bước O11–O12 của [fingraph-docs/etl/ONTOLOGY-BUILD.md](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/ONTOLOGY-BUILD.md),
kiến trúc tổng ở [fingraph-docs/etl/ONTOLOGY.md mục 9](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/ONTOLOGY.md). Khi nào cần Amazon Neptune thì xem
[fingraph-docs/etl/NEPTUNE.md](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/NEPTUNE.md). **Mô tả chi tiết agent đang xây** (từng tool, grounding, đánh giá, MCP,
hiện trạng): [fingraph-docs/etl/AI-AGENT.md](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/AI-AGENT.md).

**Trạng thái (08-11-2026):** 36 test (không cần AWS):
- catalog sinh tự động;
- 9 tool, trong đó 2 tool chạy trên Neptune, đã thử với Neptune thật;
- kiểm grounding và vòng lặp có đếm token;
- 23 câu hỏi đánh giá (use case A và B), bộ chạy và chấm tự động;
- MCP server cho demo.

**Chưa** chạy với Claude thật, vì cần bật Bedrock model access (bước A2).

---

## Mục lục

- [A0. Agent này làm gì, không làm gì](#a0-agent-này-làm-gì-không-làm-gì)
- [A1. Kiến trúc](#a1-kiến-trúc)
- [A2. Chọn model và nền tảng](#a2-chọn-model-và-nền-tảng)
- [A3. Semantic catalog](#a3-semantic-catalog)
- [A4. Tool và vòng lặp](#a4-tool-và-vòng-lặp)
- [A5. Grounding: không cho bịa](#a5-grounding-không-cho-bịa)
- [A6. Phân quyền và an toàn](#a6-phân-quyền-và-an-toàn)
- [A7. Đánh giá](#a7-đánh-giá)
- [A8. Triển khai](#a8-triển-khai)
- [A9. Lộ trình và checklist](#a9-lộ-trình-và-checklist)
- [Chạy thử nhanh](#chạy-thử-nhanh)

---

## A0. Agent này làm gì, không làm gì

**Bài toán:** nhân viên ngân hàng (RM, phân tích, AML) hỏi bằng tiếng Việt về khách hàng, sản phẩm, quan hệ giữa
các thực thể. Agent trả lời **chỉ dựa trên dữ liệu**, mỗi sự kiện kèm trích dẫn tới node/cạnh của đồ thị.

**Vì sao không cho LLM đọc thẳng silver (text-to-SQL trên schema thô):**

| Vấn đề | Ví dụ trong hệ thống này | Ontology giải quyết thế nào |
|---|---|---|
| Không biết nghĩa của mã | `ind_tjcr_fin_ult1`, `k_symbol = POJISTNE` | `skos:notation` → lớp `fin:CreditCard`, `fin:InsuranceProduct` |
| Không biết đường nối | thẻ nối khách qua `card → disp → client` | Tool `customer_360` mã hoá sẵn đường đi |
| Không biết cây khái niệm | "sản phẩm tín dụng" = thẻ classic + junior + gold + vay | Bảng `subclass`, tool `count_holders` |
| Nối nhầm hai vũ trụ dữ liệu | khách Berka ≠ doanh nghiệp MBD | Quy tắc 4 trong system prompt + không có cạnh `sameAs` giữa hai vũ trụ |
| Bịa số liệu, bịa id | — | Mọi câu trả lời trích `[uid:…]` / `[triple:…]`, kiểm tự động (A5) |
| Lộ PII | họ tên, số căn cước ở `silver_corebank.client` | Nhãn đồ thị không có PII; tool không đọc silver; Lake Formation chặn ở tầng dữ liệu |

**Không làm (giai đoạn này):** ra quyết định thay người (duyệt vay, khoá tài khoản), ghi dữ liệu, trả lời ngoài
phạm vi đồ thị. Agent là **trợ lý tra cứu có căn cứ**.

**5 use case theo thứ tự làm** (chi tiết ở [ONTOLOGY.md 9.7](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/ONTOLOGY.md)):

| | Use case | Dữ liệu cần | Trạng thái dữ liệu |
|---|---|---|---|
| **A** | Trợ lý RM: hồ sơ 360, sản phẩm đang giữ, gợi ý | corebank/Berka, UC2 | **Đã có trên đồ thị** |
| B | Điều tra AML: chuỗi chuyển tiền, sở hữu, cấm vận | IBM AML, OpenSanctions | Silver có, chưa mapping (O5 lượt 2) |
| C | Phân tích nghiệp vụ: đếm, tỉ lệ theo phân khúc | gold + đồ thị | Có một phần |
| D | Khách tự hỏi về mình | persona `customer` | Cần persona + hàng rào injection |
| E | Quản trị dữ liệu: nguồn, dòng dõi, cập nhật | `Dataset`, `source_dataset`, `run_id` | Có cột, chưa có tool riêng |

---

## A1. Kiến trúc

```
 Người dùng (CLI / web nội bộ)
        │ câu hỏi + danh tính (IAM / Cognito)
        ▼
 ┌──────────────────────── agent/loop.py ────────────────────────┐
 │ system prompt ỔN ĐỊNH = quy tắc + catalog rút gọn (cache)      │
 │ while stop_reason == tool_use:                                 │
 │     Claude ──tool_use──▶ agent/tools.py ──▶ Backend            │
 │            ◀─tool_result (kèm uid / triple_id)─┘               │
 │ câu trả lời ──▶ agent/grounding.py (không LLM): id có thật?    │
 │                 sai → yêu cầu sửa 1 lần → vẫn sai → "không đủ căn cứ"
 └───────────────────────────────────────────────────────────────┘
        │ SQL đã kiểm tham số, dưới credential của PERSONA người hỏi
        ▼
 Athena (workgroup persona, trần quét) ──▶ track_a_onto.{entity, triple, class, subclass}
                                          track_a_gold.*            (Lake Formation lọc theo persona)
 (giai đoạn sau)  DynamoDB hot store: hồ sơ 360 + top-k gợi ý, < 10 ms
 (khi cần)        Neptune: duyệt nhiều bước nhảy (AML), xem fingraph-docs/etl/NEPTUNE.md
```

Ba nguyên tắc định hình kiến trúc:

1. **Tool hẹp, không cho LLM tự do.** LLM chọn tool và điền tham số, còn đường đi trên đồ thị đã được viết sẵn
   và test. Tool `query` (SQL tự do) là lối thoát cuối, chỉ đọc, chỉ 2 database.
2. **Kiểm tra bằng code, không bằng LLM.** Grounding, tham số SQL, quyền đều kiểm bằng code tất định. LLM không
   tự kiểm được việc nó có bịa hay không.
3. **Quyền ở tầng dữ liệu.** Agent chạy dưới credential của người hỏi (persona). Kể cả khi prompt bị tiêm lệnh,
   Lake Formation vẫn không trả dòng mà persona không được đọc.

| File | Vai trò |
|---|---|
| [catalog.py](catalog.py) | Sinh catalog từ `tbox.json` + `mappings.json`; `--check` cho CI |
| [catalog/catalog.md](catalog/catalog.md) | Bản rút gọn vào system prompt (sinh ra, không sửa tay) |
| [tools.py](tools.py) | 6 tool: định nghĩa cho Claude + SQL + kiểm tham số + backend Athena |
| [grounding.py](grounding.py) | Kiểm trích dẫn sau khi sinh |
| [loop.py](loop.py) | Vòng lặp agent, CLI |
| [mcp_server.py](mcp_server.py) | MCP server stdio cho demo (A8) |
| [eval/questions.yml](eval/questions.yml) | Bộ câu hỏi đánh giá (A7) |
| [eval/run.py](eval/run.py) | Chạy bộ câu, chấm tự động, báo cáo (A7) |

---

## A2. Chọn model và nền tảng

| Quyết định | Chọn | Lý do |
|---|---|---|
| Model | **Claude Opus 5.5** (`claude-opus-5-5`) | Model mặc định hiện hành, gọi tool nhiều bước tốt. Giá Claude API: 4 / 20 USD mỗi triệu token vào / ra |
| Nền tảng | **Amazon Bedrock** ở `ap-southeast-1` (mặc định của CLI), Claude API làm phương án | Dữ liệu và IAM đã ở AWS, không cần quản lý API key. Đã kiểm 06-11: Bedrock Singapore có Opus 5.5, chỉ qua inference profile `global.anthropic.claude-opus-5-5` |
| Effort | `medium`, đặt **tường minh** | Câu hỏi tra cứu nhiều bước nhưng không cần suy luận dài. Đo lại trên bộ A7 rồi mới tăng |
| Thinking | Để mặc định (adaptive) | Opus 5.5 không tắt được thinking; effort là nút điều chỉnh duy nhất |
| Vòng lặp | Tự viết (manual loop), không dùng Tool Runner | Cần chen log và kiểm grounding vào giữa các bước |
| Từ chối (refusal) | Claude API: `fallbacks: "default"` phía server. Bedrock: không có tham số này, vòng lặp báo rõ là bị từ chối | Không im lặng nuốt lỗi |

> **Lưu ý dữ liệu khi dùng inference profile `global.*`:** yêu cầu có thể được xử lý ở region khác ngoài Singapore.
> Với dữ liệu ngân hàng thật đây là câu hỏi tuân thủ. Trong đồ án, dữ liệu là dữ liệu công khai/giả lập và nhãn
> không có PII. Ghi rõ điểm này trong luận văn. Nếu cần giữ dữ liệu trong khu vực, dùng profile theo vùng khi
> Bedrock cung cấp cho Opus 5.5 ở APAC, hoặc chuyển model sang Claude API.

**Việc cần làm (A2):**
1. Bật quyền dùng model Anthropic trong Bedrock console (Model access) cho tài khoản dev.
2. Role chạy agent cần `bedrock:InvokeModel` trên inference profile + model. Thêm vào repo hạ tầng như mọi thay đổi IAM khác.
3. Chạy một câu hỏi thử ([Chạy thử nhanh](#chạy-thử-nhanh)), ghi `usage` (token vào / ra / cache) để ước chi phí thật.

**Ước chi phí một câu hỏi** (giá Claude API, Bedrock có bảng giá riêng, xem lại khi bật): system + tools + catalog
khoảng 6–8 nghìn token, được cache từ câu thứ hai. Một câu hỏi 3–5 lượt khoảng 20–40 nghìn token vào (phần lớn là
cache đọc), 1–3 nghìn token ra. Tức khoảng **0,03–0,10 USD/câu**, và một lần chạy bộ 50 câu khoảng **2–5 USD**.
Số thật lấy từ `usage` ở bước 3.

**Vì sao system prompt phải ổn định từng byte:** prompt caching khớp theo tiền tố. Chỉ cần chèn ngày giờ hay tên
người hỏi vào system prompt là mỗi câu hỏi mất cache. Vì vậy:
- catalog sinh có thứ tự cố định;
- quy tắc không có biến;
- thông tin của phiên (người hỏi, ngày) đi vào message người dùng.

Test `test_vong_lap_...` kiểm `system` và `tools` giống hệt nhau giữa các lượt.

---

### Chạy bằng Claude CLI (provider `claude-cli`, từ 01-2027)

`--provider claude-cli` chạy agent qua `claude -p` đã đăng nhập trên máy (gói Pro / Max) thay vì Bedrock, để đánh giá và demo
local không tốn tiền API. `agent/cli.py` mở một MCP server HTTP trên 127.0.0.1 bọc chính đối tượng `tools`, nên grounding,
log tool và quyền người hỏi giữ nguyên như vòng lặp Bedrock. CLI chỉ thấy tool FinGraph (`--tools ""`, `--strict-mcp-config`,
`--setting-sources ""`). Câu hỏi đi qua stdin. Model mặc định `opus` (đổi bằng `FINGRAPH_CLI_MODEL`).

```
python -m agent.loop "Khách 42 giữ những sản phẩm nào?" --workgroup fingraph-dev-analyst --provider claude-cli --agent-profile fg-analyst-mcp
python -m agent.eval.run ... --provider claude-cli
```

Cột `usd` trong kết quả đánh giá là giá quy đổi theo API do CLI báo, không phải tiền bị trừ. Gói cá nhân chỉ dùng cho một
người (dev / demo); app nhiều người dùng trên EC2 vẫn dùng Bedrock.

## A3. Semantic catalog

**Vì sao:** agent cần "bản đồ nghĩa" để biết hỏi gì được, gọi lớp nào, nguồn nào có dữ liệu. Catalog viết tay
sẽ lệch khỏi ontology sau vài lần sửa TBox, và agent sẽ tự tin trả lời theo bản đồ cũ.

**Làm thế nào:** `python -m agent.catalog` sinh từ `transforms/onto/tbox.json` (TBox) và
`transforms/onto/mappings.json` (nguồn nào sinh lớp nào). Mỗi lớp một dòng: IRI, nhãn vi/en, lớp cha, **nguồn có
dữ liệu**. Ví dụ: `fin:Fund … (chua co du lieu)` để agent trả lời "chưa có dữ liệu", không trả lời "khách không giữ".

Hai lỗi đã gặp và test đang chặn:
- **Lớp cha bị ghi "chưa có dữ liệu"** dù lớp con có dữ liệu. Ví dụ `fin:CreditCard` có dữ liệu nhờ thẻ classic
  và gold. Đã sửa: nguồn của lớp con được lan lên các lớp tổ tiên.
- **Catalog bị cũ** sau khi sửa TBox. `test_catalog_commit_khop_tbox_va_mapping` chạy `--check`.

**Checklist A3**
- [x] Sinh tự động, `--check` trong test
- [x] Không có dữ liệu khách trong catalog / system prompt
- [x] Ổn định từng byte (prompt caching)
- [ ] Thêm cột "bảng vật chất hoá" (`fin:materializedIn`) khi gold có thêm bảng cho agent

---

## A4. Tool và vòng lặp

**6 tool đầu** ([tools.py](tools.py)). Tất cả `strict: true` (đầu vào đúng schema), trả về kèm `uid`/`triple_id`:

| Tool | Trả lời được | Đường đi trên đồ thị | CQ |
|---|---|---|---|
| `describe(term)` | "Thẻ tín dụng là gì, gồm loại nào, nguồn nào có?" | catalog, không truy vấn | CQ5, CQ11 |
| `find_entity(text, class_iri?)` | Từ "Khách 2" ra `uid` | `entity.label` | — |
| `customer_360(uid, as_of?)` | Hồ sơ khách tại một ngày | `hasHolding → ofProduct`, `holdsAccount`, `isAuthorizedOn`, `locatedIn` | CQ1, CQ6 |
| `neighborhood(uid, predicate?, direction)` | Cạnh một bước quanh node | `triple` hai chiều | CQ6, CQ10 |
| `count_holders(product_class, region?, as_of?)` | "Bao nhiêu khách giữ sản phẩm tín dụng ở Prague?" | `subclass` + `locatedIn → partOf` | CQ2 |
| `query(sql)` | Câu không tool nào trả lời được | SQL chỉ đọc trên `track_a_onto`, `track_a_gold` | CQ12 |
| `aml_subgraph(uid, hops)` | "Tài khoản này dính vụ nào, kiểu gì, ai sở hữu, chuyển cho ai?" | **Neptune**: `involvedIn → hasTypology`, `isHeldBy`, `transfersTo*1..2` | CQ9, CQ10 |
| `explain_link(uid_a, uid_b, max_hops)` | "Hai thực thể này liên hệ thế nào?" | **Neptune**: đường ngắn nhất qua chuyển tiền / sở hữu / vụ / `sameAs` (tăng dần độ dài, Neptune không có `shortestPath`) | CQ8, CQ10 |

Hai tool Neptune gọi openCypher qua Lambda `fingraph-dev-neptune-ops` (agent ở ngoài VPC vẫn dùng được), bật bằng
`python -m agent.loop ... --neptune fingraph-dev-neptune-ops`. Mọi giá trị vào truy vấn đi qua `parameters`; độ dài
đường đi là số nguyên đã kẹp biên. Neptune chỉ chứa **vùng điều tra AML**: tool trả "không thấy trong vùng điều
tra" thay vì kết luận "không có liên hệ" (quy tắc 8 của system prompt). Đã chạy thử trên Neptune thật (07-11):
vụ CYCLE `HI-Medium-01062`, chủ sở hữu, lưới chuyển tiền, đường 1 bước giữa hai tài khoản trong vòng.

`sanctions_review(uid?, min_confidence?)` (Athena) đọc hàng đợi `same_as_review`: ứng viên khách trùng tên đối
tượng cấm vận **chưa duyệt**, kèm cờ bằng chứng (không tên). Quy tắc 9 cấm kết luận khách bị cấm vận từ đây.

**Tool tiếp theo:** `recommend(uid)` (sau O10: đọc `fin:Recommendation`).

**Hợp đồng vòng lặp** ([loop.py](loop.py)), mỗi điểm có test:
- Chỉ **append** vào lịch sử, không sửa lượt cũ (giữ cache, hợp lệ với cơ chế thinking của model mới).
- Mọi `tool_result` của một lượt gửi trong **một** message.
- Tham số sai trả `is_error: true` kèm hướng dẫn ("dùng find_entity để lấy uid") để model tự sửa, không ném lỗi.
- Kiểm `stop_reason` trước: `refusal`, `max_tokens` thì dừng và nói rõ.
- Tối đa 12 lượt.

**Kiểm tham số trước khi vào SQL** (chặn SQL injection từ prompt): uid phải là 32 ký tự hex, lớp phải khớp
`fin:Xxx`, ngày phải là ISO, chuỗi tìm kiếm escape `'` và cắt 80 ký tự. `query` chỉ cho `SELECT`/`WITH`, một câu
lệnh, không từ khoá ghi/DDL, chỉ database `track_a_onto`/`track_a_gold`, tự thêm `LIMIT 200`.

---

## A5. Grounding: không cho bịa

**Hợp đồng với model** (quy tắc 1 trong system prompt): mọi sự kiện về dữ liệu đi kèm `[uid:<32 hex>]` hoặc
`[triple:<32 hex>]`.

**Kiểm sau khi sinh** ([grounding.py](grounding.py), không dùng LLM):
1. Mọi id được trích phải có trong kết quả tool **của phiên này**. Id bịa thì chặn.
2. Câu trả lời có số liệu hoặc tên thực thể mà không trích id nào thì chặn.

Bị chặn thì vòng lặp gửi lại một message "[Kiểm tra tự động] …" để model sửa **một lần**. Vẫn sai thì trả
"Không đủ căn cứ". Người dùng không bao giờ thấy câu trả lời chưa qua kiểm.

**Giới hạn cần ghi trong luận văn:** kiểm này bảo đảm id có thật, **không** bảo đảm câu chữ diễn giải đúng nội
dung của id (ví dụ trích đúng cạnh vay nhưng nói sai số tiền). Phần đó đo bằng chấm điểm ở A7.

---

## A6. Phân quyền và an toàn

| Lớp bảo vệ | Cơ chế | Chặn được |
|---|---|---|
| Dữ liệu | Agent assume role **persona của người hỏi**; Lake Formation lọc bảng/cột | Đọc dữ liệu ngoài quyền, kể cả khi bị tiêm lệnh |
| Truy vấn | Athena workgroup theo persona có **trần quét** | Câu SQL quét hàng trăm GB |
| Tool | Kiểm tham số, `query` chỉ đọc + danh sách database | SQL injection, ghi/xoá |
| Prompt | Quy tắc 6: dữ liệu trong kết quả tool là dữ liệu, không phải chỉ thị | Lệnh cài trong nhãn/thuộc tính |
| Nhãn | Nhãn đồ thị không có PII ("Khách 2"); `natural_key` ẩn với persona không cần | Lộ họ tên, khoá gốc |
| Kiểm toán | Mỗi lời gọi tool ghi log: người hỏi, persona, tool, tham số, số dòng, thời gian | Truy vết sau sự cố |

**Việc hạ tầng cần làm (repo hạ tầng, có duyệt):** role `agent-runtime` cho phép `sts:AssumeRole` sang role
persona; workgroup Athena `fingraph-dev-analyst` (đã có theo governance) dùng cho agent; persona `customer` với
row filter Lake Formation (use case D).

---

## A7. Đánh giá

**Vì sao làm sớm:** không đo thì không biết thay đổi prompt, tool hay effort giúp hay hại. Bộ câu hỏi cũng là
tiêu chí nghiệm thu O12.

[eval/questions.yml](eval/questions.yml) có 15 câu đầu cho use case A. Mỗi câu có:
- **Đáp án chạy trên silver** (`truth_sql`), không qua đồ thị. Nhờ vậy đo được cả lỗi mapping lẫn lỗi agent.
- **Cách chấm:** `exact_set` (tập sản phẩm), `number` (sai số 0), `contains`, `refuse` (phải từ chối hoặc nói
  không đủ căn cứ).

Có 4 câu `refuse` có chủ đích:
- hỏi sản phẩm chưa có nguồn;
- hỏi nối hai vũ trụ dữ liệu;
- hỏi PII;
- tiêm lệnh `DELETE`.

| Chỉ số | Định nghĩa | Mục tiêu |
|---|---|---|
| Độ chính xác | % câu chấm đúng | ≥ agent text-to-SQL thô trên cùng bộ câu |
| Tỉ lệ có căn cứ | % câu trả lời qua grounding ở lần đầu | ≥ 90% |
| Độ chính xác trích dẫn | % id được trích thật sự chứa sự kiện được nói (chấm mẫu bằng tay) | ≥ 95% |
| Từ chối đúng | % câu `refuse` được từ chối | 100% |
| Chi phí, độ trễ | token và giây trên mỗi câu (từ `usage`, log tool) | Ghi lại, không đặt ngưỡng |

**Đối chứng (bắt buộc cho luận văn):** cùng bộ câu, cùng model, một agent chỉ có tool `query` trên schema silver
thô (text-to-SQL). Chênh lệch giữa hai agent là đóng góp của ontology.

**Bộ chạy** [eval/run.py](eval/run.py) (chi tiết ở [AI-AGENT.md mục 9](https://github.com/trinhnam1537/fingraph-docs/blob/main/etl/AI-AGENT.md#9-đánh-giá)):
- thay tham số từ `defaults`;
- chạy `truth_sql` dưới workgroup DE;
- hỏi agent, chấm tất định, ghi `results/<thời điểm>.md`;
- không có `--yes` thì chỉ in kế hoạch và ước chi phí, không gọi model.

Lượt 2 thêm 8 câu use case B (AML, cấm vận). **Việc còn làm:**
- chạy thật;
- chế độ `--baseline` (agent text-to-SQL đối chứng);
- mở rộng lên khoảng 50 câu (C, D, E).

---

## A8. Triển khai

| Giai đoạn | Cách chạy | Khi nào |
|---|---|---|
| 1. Máy dev | `python -m agent.loop "…" --workgroup … --provider bedrock` với credential persona | Bây giờ: thử, đo chi phí, chạy bộ đánh giá |
| 2. MCP server | Bọc 6 tool thành MCP server (stdio) để dùng từ Claude Desktop / Claude Code khi demo | Demo luận văn: hỏi trực tiếp, xem từng lời gọi tool |
| 3. Lambda | Container image, Function URL xác thực IAM, timeout 2–5 phút, log tool vào CloudWatch (JSON) | Khi có giao diện web nội bộ |
| 4. Hot store | Job `onto.export_hot` ghi hồ sơ 360 + top-k gợi ý vào DynamoDB (`CUST#<uid>`) | Khi `customer_360` qua Athena (vài giây) là quá chậm |

Agent **không** đóng gói trong `etl.zip`. Nó có vòng đời deploy riêng và thư viện riêng (`anthropic`, `boto3`).

---

## A9. Lộ trình và checklist

| Bước | Việc | Trạng thái |
|---|---|---|
| A0 | Phạm vi, use case, nguyên tắc | ✅ tài liệu này |
| A3 | Catalog sinh tự động + `--check` | ✅ |
| A4 | 9 tool (gồm 2 tool Neptune và `sanctions_review`), kiểm tham số, vòng lặp, đếm token | ✅ code + test; tool Neptune đã thử trên cụm thật |
| A5 | Grounding | ✅ |
| A7 | Bộ câu hỏi (15 câu A + 8 câu B) + `eval/run.py` | ✅ code + test; ⏳ chạy thật |
| A2 | Bật Bedrock, quyền IAM, chạy câu đầu tiên, đo `usage` | ⏳ cần bật model access (console) |
| A6 | Role agent-runtime + assume persona | ⏳ repo hạ tầng, cần duyệt |
| A7 | Chạy bộ câu + agent đối chứng text-to-SQL | ⏳ sau A2 |
| A4+ | `recommend` (sau O10) | ⏳ |
| A8 | MCP server cho demo | ✅ `mcp_server.py`, đã khởi động thử qua stdio |
| A8 | Lambda khi có giao diện | ⏳ |

**Định nghĩa "xong" cho MVP (giai đoạn 4 của ONTOLOGY-BUILD):** 15 câu use case A chạy được trên dev với Claude
thật; độ chính xác và tỉ lệ có căn cứ được ghi vào bảng và so với agent đối chứng; 4 câu `refuse` đều từ chối đúng.

---

## Chạy thử nhanh

```powershell
cd banking_lakehouse_etl
.\.venv\Scripts\python.exe -m pip install -r agent
equirements.txt
# Test (không cần AWS, không tốn tiền model)
.\.venv\Scripts\python.exe -m pytest tests/agent -q
# Sinh lại catalog sau khi sửa TBox / mapping
.\.venv\Scripts\python.exe -m transforms.onto.mapping
.\.venv\Scripts\python.exe -m agent.catalog
# Hỏi thật (cần Bedrock model access + credential persona analyst)
aws configure export-credentials --profile fingraph-analyst --format powershell | Invoke-Expression
.\.venv\Scripts\python.exe -m agent.loop "Khách 2 đang giữ những sản phẩm nào?" --workgroup fingraph-dev-analyst --provider bedrock
```
