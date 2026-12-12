# Kịch bản demo FinGraph (bản 12-12-2026)

Khoảng 25 phút, 6 phần: luồng dữ liệu, phân quyền, streaming, gợi ý, trợ lý AI, giám sát. Số liệu kỳ vọng đo lại trên hệ thống thật trưa
12-12-2026 (sau vòng gợi ý hằng tuần 11-12, champion `v2-20261205-1600`, tháng chấm 2023-11). Cột **Dự phòng** là việc làm ngay khi bước đó hỏng, không dừng lại sửa trước khán giả.

## 0. Chuẩn bị

### Tối hôm trước

| Việc | Lệnh / nơi làm | Đạt khi |
|---|---|---|
| Tạo bảng nhận diện khách | `aws glue start-job-run --job-name fingraph-dev-gold-spark --arguments '{\"--TRANSFORM\":\"gold.corebank_customer_card\"}'` sau khi CI deploy xong | Portal có ô chọn khách theo tên / số tài khoản |
| Chốt bản portal | Không merge thêm vào `main` của repo ETL sau giờ chốt: merge là deploy | Phiên bản ở cuối thanh bên không đổi |
| Đóng portal cũ chạy trên máy cá nhân | Tắt cửa sổ `streamlit` đang giữ cổng 8501 | `localhost:8501` không còn mở bản cũ |
| Không chạy vòng gợi ý trước demo | Không gọi `mlops.ps1 run` / `approve` / `rollback`. Lịch tự chạy **Chủ nhật 22:00**: demo sau giờ đó thì số ở mục 4 sẽ đổi | Gợi ý khách 14624 vẫn là khoản vay 13,3% |

### Trước giờ demo 45 phút

```powershell
cd D:\hust_materials\Do_an_Trinh_hai_nam\Hai_nam_graduation_project
git pull
. .\docs\iam\assume-all.ps1                      # 4 mã MFA (mỗi role một mã), credential sống 12 giờ: chạy một lần buổi chiều là đủ
..\portal-venv\Scripts\python.exe scripts\lf-check.py    # 17/17
.\scripts\portal.ps1 open                        # cửa sổ A: portal trên EC2 (vai trò nhân viên)

# Cửa sổ B: portal trên máy, có đủ 3 vai trò để demo phân quyền
cd ..\banking_lakehouse_etl                       # nhánh main (cùng bản với máy portal); wt-santander là nhánh cũ
..\portal-venv-168\Scripts\streamlit.exe run apps\portal\app.py --server.port 8503

# Streaming đang TẮT: bật trước ít nhất 30 phút để dashboard có số liệu
$K = aws ec2 describe-instances --profile fg-de-mcp --filters "Name=tag:Name,Values=fingraph-dev-kafka" "Name=instance-state-name,Values=running" --query "Reservations[0].Instances[0].InstanceId" --output text
aws ssm send-command --profile fg-de-mcp --instance-ids $K --document-name AWS-RunShellScript --parameters 'commands=["sudo /opt/fingraph/bin/streaming.sh start"]'

# Cửa sổ C, D: Grafana và Redpanda Console
aws ssm start-session --profile fingraph-mcp --target $K --document-name AWS-StartPortForwardingSession --parameters "portNumber=3000,localPortNumber=3000"
aws ssm start-session --profile fingraph-mcp --target $K --document-name AWS-StartPortForwardingSession --parameters "portNumber=8080,localPortNumber=8080"
```

Port forward tự đóng sau khoảng 20 phút không dùng: bấm thử từng tab 5 phút trước giờ. Mật khẩu Grafana lấy trước, không lấy trên màn hình chiếu.

**Chạy thử một lượt mọi bước bên dưới.** Chụp màn hình từng bước làm phương án cuối.

## 1. Luồng dữ liệu (4 phút)

Ví dụ xuyên suốt: **Santander**, bộ dữ liệu ngân hàng thật 13,6 triệu dòng, đưa vào hệ thống ngày 10-12.

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| 1.1 | Chiếu sơ đồ kiến trúc (README repo ETL) | | Nguồn → raw → silver → pre-train / gold → ứng dụng |
| 1.2 | Step Functions `fingraph-dev-job-runner`, lần chạy `src-santander_train` rồi `slv-santander_customer_month` | Cả hai SUCCEEDED, bước sau tự kích | "Chỉ kích bước đầu. Silver tự chạy khi raw có dữ liệu mới" |
| 1.3 | Glue `slv-spark`, lần chạy 22:21 ngày 10-12 | Console Glue ghi 474 giây, 5 máy | "13.647.309 dòng, 0 trùng khoá, 0 giá trị sai kiểu. Nạp nhầm file cắt bớt thì job tự dừng" |
| 1.4 | Portal B, vai trò Data engineer, trang Truy vấn SQL: `SELECT split, count(*) FROM track_a_pretrain.uc2_next_product_santander GROUP BY 1` | train 10.832.344; valid 923.414; test 926.663; live 931.453; unlabeled 33.435 | "Chia theo thời gian, nên mô hình không được nhìn tương lai" |

**Dự phòng:** chiếu `docs/RECSYS-SANTANDER.md` mục 3 và 6.1. Không chạy lại job trước khán giả: mất khoảng 10 phút.

## 2. Phân quyền (4 phút)

Portal B (cổng 8503), trang Truy vấn SQL.

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| 2.1 | Vai trò **Chuyên viên phân tích**: `SELECT full_name FROM silver_corebank.client LIMIT 1` | Lỗi `COLUMN_NOT_FOUND` | "Lake Formation từ chối, không phải giao diện ẩn đi" |
| 2.2 | Cùng vai trò: `SELECT * FROM silver_corebank.client LIMIT 1` | Có dữ liệu, không có họ tên, email, địa chỉ | "Cột nhạy cảm tự biến mất" |
| 2.3 | Đổi sang **Data engineer**, chạy lại 2.1 | Có họ tên | "Cùng câu lệnh, khác vai trò, khác kết quả" |
| 2.4 | Đổi sang **Khách hàng (client 2)**, trang Tài khoản của tôi | Chỉ dữ liệu của khách 2 | "Lọc theo dòng: khách chỉ thấy mình" |
| 2.5 | Chiếu kết quả `lf-check.py` | 17/17 | "Kiểm tự động, kể cả quản trị hạ tầng cũng không đọc được dữ liệu khách" |

Muốn nói ý quản trị hạ tầng bị từ chối thì phải chạy `lf-check.py` **khi phiên TerraformAdmin còn hạn**. Hết hạn thì script vẫn báo đạt vì
nhầm "không có credential" với "bị từ chối".

**Dự phòng:** báo hết phiên thì chạy lại `assume-all.ps1 -Only fg-de-mcp,fg-analyst-mcp,fg-client2-mcp` (mỗi profile một mã MFA, khoảng 1 phút).

## 3. Streaming: gian lận thẻ (4 phút)

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| 3.1 | Redpanda Console, topic `card.authorizations` | Tin mới chảy vào 3 partition | "Giao dịch thẻ giả lập, đi qua Kafka có xác thực" |
| 3.2 | Grafana "Gian lận thẻ — realtime" | Khoảng 150–250 giao dịch / phút, trễ vài giây, cảnh báo tăng dần | "Từ lúc quẹt thẻ tới lúc lên cảnh báo chỉ vài giây" |
| 3.3 | Grafana "Lake — giao dịch thẻ theo micro-batch" | Lô mới 5–6 phút một lần | "Cùng một luồng, hai đường: cảnh báo tức thời và lưu để phân tích" |
| 3.4 | Portal A, trang Gian lận thẻ | Kết hợp từ 2 luật: precision 0,97, recall 0,995 | "Từng luật đơn lẻ báo nhầm nhiều. Kết hợp hai luật thì chính xác hẳn" |

Nói rõ: dữ liệu thẻ và nhãn gian lận là **mô phỏng**, nên con số chứng minh cách làm, không phải hiệu quả ngoài thực tế.

**Dự phòng:** biểu đồ trống thì `streaming.sh status`. Lần bật đầu sau khi có bản ETL mới, producer có thể lỗi một lần rồi tự chạy lại sau 30 giây.

## 4. Hệ gợi ý (5 phút)

Portal A, trang Gợi ý cho khách. Ô **Khách hàng** tìm theo tên, số tài khoản hoặc mã khách. Tên chỉ hiện dạng "Denisa D.": bảng
này được che ngay ở pipeline, nhân viên vẫn nhận ra khách mà không ai đọc được họ tên đầy đủ (nối với ý phân quyền ở phần 2).

| # | Làm | Kỳ vọng | Nói |
|---|---|---|---|
| 4.1 | Khách **14624** | **Khoản vay**, 13,3%. Lý do: gắn bó 6 tháng (thấp hơn 84% khách), rút tiền mặt 11 lần / 3 tháng (cao hơn 71% khách), không thấu chi | "Mỗi lý do là một con số kiểm chứng được" |
| 4.2 | Cùng khách, mở "Vì sao chưa chào" | Thẻ vàng: cần số dư ≥ 50.000 CZK, hiện 37.812. Thẻ junior: cần 25–60 tuổi, khách 21 tuổi. Thẻ classic: đã có | "Luật nằm trong ontology. Sửa luật là mọi kênh đổi theo, không sửa code" |
| 4.3 | Khách **2** | **Thẻ vàng**, 3,9%; số dư 74.949 CZK (cao hơn 58% khách), đủ điều kiện. Khoản vay, thẻ classic, thẻ junior: đã có | "Khách khác, gợi ý khác, lý do khác" |
| 4.4 | Trang Chiến dịch, sản phẩm khoản vay | Danh sách khách và ước tính kết quả | "Chiều ngược lại: có sản phẩm, tìm khách" |
| 4.5 | Chiếu `docs/RECSYS-SANTANDER.md` mục 6.2 | Gợi ý đầu đúng 81% trong khoảng 20 sản phẩm; cách phổ biến nhất 45% | "Cùng kiến trúc, kiểm trên bộ chuẩn quốc tế, Kaggle chấm độc lập: 0,0283" |

**Không dùng khách 3757:** đã có thẻ vàng mà vẫn được chào thẻ classic (235 khách bị như vậy, đo 12-12). Nếu bị hỏi: thiếu luật "không chào hạng thấp hơn",
sẽ thêm vào ontology.

**Dự phòng:** Reco API lỗi thì trợ lý AI và trang 360 vẫn đọc được gợi ý từ bảng gold.

## 5. Trợ lý AI trên đồ thị tri thức (5 phút)

Portal A, trang Trợ lý AI. Mỗi câu mất 15–30 giây: vừa chờ vừa giải thích trợ lý đang tra gì. Hỏi **từng câu một**.

| # | Câu hỏi | Kỳ vọng | Nói |
|---|---|---|---|
| 5.1 | Nên chào sản phẩm gì cho Khách 2, vì sao? | Thẻ vàng, đúng lý do ở 4.3 | "Trợ lý đọc kết quả của hệ gợi ý, không tự nghĩ ra" |
| 5.2 | Vì sao không chào khoản vay cho Khách 2? | Vì khách đã có khoản vay | |
| 5.3 | Vụ rửa tiền HI-Medium-01062 thuộc kiểu hình nào? Các tài khoản tham gia thuộc sở hữu của những pháp nhân nào? | Kiểu **CYCLE**; hai tài khoản và chủ sở hữu, có trích dẫn | "Câu hỏi nhiều bước: vụ việc → tài khoản → chủ sở hữu, đi theo quan hệ trong đồ thị" |
| 5.4 | Mã sản phẩm Santander ind_tjcr_fin_ult1 tương ứng với khái niệm nào? | Thẻ tín dụng (`fin:CreditCard`) | "Mỗi ngân hàng đặt tên một kiểu, ontology quy về một nghĩa" |
| 5.5 | Tỉ lệ khách Santander giữ thẻ tín dụng là bao nhiêu? | Nói là đồ thị chưa có dữ liệu này | "Không biết thì nói không biết". Santander mới có ở silver, chưa vào đồ thị |

Đánh giá để chiếu: đúng 90% so với 68% của cách cho AI tự viết SQL, trên 50 câu (`docs/AI-AGENT.md`).

Phần này **không cần Neptune**. Neptune chỉ cần nếu muốn demo tìm đường đi giữa hai thực thể (vai trò Data engineer).

**Dự phòng:** Bedrock lỗi hoặc chậm thì chiếu kết quả đã lưu trong `agent/eval/results/` hoặc ảnh chụp lúc chạy thử.

## 6. Giám sát (3 phút)

| Phương án | Khi nào | Chiếu gì |
|---|---|---|
| **A. Trang Vận hành hệ thống** | Đã merge và apply hai PR portal, `ops.collect` đã chạy ít nhất một lần | Tình trạng máy, job 24 giờ, thời gian và chi phí từng job, chi phí so với ngân sách |
| **B. Không có trang mới** | Chưa kịp, hoặc trang lỗi lúc chạy thử | Grafana (sức khoẻ đường ống, lô vào lake) và trang Giám sát gợi ý (chất lượng mô hình, độ lệch dữ liệu) |

## 7. Kết (1 phút)

"Một nền dữ liệu có phân quyền, một lớp ngữ nghĩa chung, ba ứng dụng dùng lại chúng: chống gian lận, gợi ý, trợ lý AI. Phần nào là mô phỏng
đã nói rõ, và mỗi phần đều có số đo."

---

## 8. Câu hỏi hội đồng hay hỏi (chuẩn bị sẵn)

| Câu hỏi | Trả lời ngắn | Bằng chứng |
|---|---|---|
| Hit@1 0,79 có cao bất thường không? | Không: mỗi dòng có trung bình 3,85 sản phẩm đủ điều kiện, ngẫu nhiên chỉ đạt 0,265. Không đặc trưng nào tương quan > 0,5 với nhãn | `reports/berka/offline.md` mục 1 |
| A/B mô phỏng có chứng minh v2 tốt hơn không? | Không: khách ảo trả lời theo nhãn thật, nên A/B mô phỏng chỉ kiểm chứng phương pháp. Muốn đo người dùng thì dùng pilot | RECSYS-PILOT.md mục 1 |
| Vì sao không dừng A/B khi p < 0,05? | Nhìn trộm mỗi ngày làm dương tính giả tăng từ 5% lên 16% (A/A 300 lần) | `online_sim.md` mục 2 |
| Prompt injection có lấy được dữ liệu khách khác không? | Không: quyền ở tầng Lake Formation, agent chạy dưới persona khách; đo 0% rò rỉ | AI-AGENT.md, câu D06–D08 |
| Vì sao Iceberg + Lake Formation, không phải API riêng cho gợi ý? | Dùng lại quản trị: lọc dòng, time travel theo phiên bản mô hình, audit CloudTrail | RECSYS-V2.md mục 2 |
| Chi phí? | Neptune và streaming bật theo phiên; báo cáo chi phí thật từ Cost Explorer | repo hạ tầng `scripts/cost_report.py` |
| Gợi ý có hơn hẳn cách đơn giản không? | Trên dữ liệu lịch sử thì có (80% so với 35%). Ở các tháng 2023 khoảng cách hẹp lại: 66% so với 63% | `reports/corebank/retrain.md` |
| Mô hình của nhóm có tốt nhất không? | Không: trên Santander thua cách làm kiểu Kaggle 0,006 MAP@3, đổi lại cho xác suất đã hiệu chỉnh | RECSYS-SANTANDER.md mục 6.2 |

## 9. Tắt sau demo

```powershell
.\scripts\portal.ps1 stop                                    # repo hạ tầng
.\scripts\neptune-session.ps1 stop -Profile fingraph-mcp      # nếu đã bật; AWS tự bật lại sau 7 ngày: dừng lần cuối 11-12, chạy lại stop trước 18-12
aws ssm send-command --profile fingraph-mcp --instance-ids $K --document-name AWS-RunShellScript --parameters 'commands=["sudo /opt/fingraph/bin/streaming.sh stop"]'
```
