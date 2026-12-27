"""Đọc và kiểm tra entry cấu hình nguồn; schema phải khớp với Terraform (`yamldecode`) vì cùng file YAML được đọc ở hai phía."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class CdcMode(str, Enum):
    """Hai chế độ kéo: CDC1 incremental theo checkpoint (append), CDC5 full snapshot (ghi đè).
    Chọn sai là lỗi im lặng nguy hiểm nhất: CDC1 trên nguồn bị sửa hồi tố sẽ bỏ sót thay đổi."""

    CDC1 = "cdc1"
    CDC5 = "cdc5"


class SourceType(str, Enum):
    API = "api"
    JDBC = "jdbc"
    KAFKA = "kafka"
    S3FILE = "s3file"
    HTTPFILE = "httpfile"
    ONEDRIVE = "onedrive"


class Engine(str, Enum):
    """Loại Glue job: PYTHON_SHELL (mặc định, rẻ) cho API/bảng nhỏ; SPARK (≥2 DPU) chỉ khi dữ liệu không vừa một tiến trình."""

    PYTHON_SHELL = "python_shell"
    SPARK = "spark"


@dataclass
class ApiSource:
    base_url: str
    path: str = ""
    method: str = "GET"
    headers: Dict[str, str] = field(default_factory=dict)
    query: Dict[str, Any] = field(default_factory=dict)
    # Đường tới mảng bản ghi trong JSON (chấm phân cách, "" = cả response); ở raw_mode=response chỉ dùng để dừng phân trang và lấy mốc CDC1.
    records_path: str = ""
    # Raw ghi gì: response (mỗi HTTP response nguyên văn một dòng, giữ envelope) | records (bóc theo records_path).
    raw_mode: str = "response"
    # Phân trang. none | page | cursor | offset
    pagination: str = "none"
    page_param: str = "page"
    page_size_param: str = "limit"
    page_size: int = 500
    cursor_path: str = ""
    cursor_param: str = "cursor"
    max_pages: int = 200
    # Tên secret trong Secrets Manager; giá trị được nạp vào headers/query
    # theo secret_inject. KHÔNG bao giờ để khoá thật trong YAML.
    secret_name: Optional[str] = None
    secret_inject: Dict[str, str] = field(default_factory=dict)
    rate_limit_per_sec: float = 5.0
    timeout_seconds: int = 30
    # Gọi theo cửa sổ ngày (CDC1) cho API chỉ trả MỘT ngày mỗi lần (tỷ giá VCB); mốc là ngày đã gọi (watermark_column: _window).
    date_window: Optional["DateWindow"] = None


@dataclass
class DateWindow:
    param: str
    format: str = "%Y-%m-%d"
    step_days: int = 1
    # Dừng trước hôm nay N ngày: dữ liệu của ngày đang chạy còn đổi (tỷ giá
    # công bố nhiều lần trong ngày), chỉ kéo những ngày đã chốt.
    end_offset_days: int = 1
    # Múi giờ của nguồn để xác định "hôm nay" (VCB: +7)
    utc_offset_hours: int = 0
    # Trần số cửa sổ mỗi lần chạy: backfill nhiều năm chia ra nhiều lần chạy,
    # checkpoint giữ chỗ dừng.
    max_windows: int = 400


@dataclass
class JdbcSource:
    """Nguồn quan hệ: entry khai NGUYÊN câu SQL, framework chỉ bind tham số (xem `sourcing/sqltemplate.py`)."""

    # Secrets Manager chứa host/port/username/password/dbname
    secret_name: str
    query: str
    driver: str = "postgresql"  # postgresql | mysql
    # Tham số tĩnh, tham chiếu bằng :ten. Orchestrator override được
    # (jdbc.params.limit) để thử nhanh mà không sửa câu SQL.
    params: Dict[str, Any] = field(default_factory=dict)
    # Số dòng mỗi lô ghi xuống S3 / mỗi lần fetch của cursor
    fetch_size: int = 5_000
    # > 0: chia khúc theo keyset (SQL cần `LIMIT :chunk_size` và `> :watermark`); cột mốc phải DUY NHẤT, tăng dần (int).
    chunk_size: int = 0
    # Câu lệnh chạy sau khi kết nối, trước truy vấn (SET statement_timeout...)
    init_sql: List[str] = field(default_factory=list)
    # Mở phiên READ ONLY. SQL do entry tự viết -> đây là hàng rào ở phía DB.
    read_only: bool = True
    # CHỈ engine spark: Spark JDBC đọc SONG SONG, khai MỘT trong `column` (+ num_partitions | rows_per_partition, bound tự tính)
    # hoặc `predicates` (phải PHỦ HẾT và KHÔNG CHỒNG nhau, nếu không mất/trùng dòng). Xem sourcing/spark_main.py.
    parallel: Dict[str, Any] = field(default_factory=dict)


@dataclass
class KafkaSource:
    bootstrap_servers: str
    topic: str
    group_id: str
    # earliest chỉ có tác dụng lần chạy đầu; sau đó checkpoint quyết định
    auto_offset_reset: str = "earliest"
    max_records_per_run: int = 500_000
    poll_timeout_seconds: float = 10.0
    # SASL/SCRAM (khong TLS, broker chi trong VPC); bo trong = PLAINTEXT. Mat khau KHONG ghi YAML: dung "${KAFKA_SASL_PASSWORD}".
    sasl_username: str = ""
    sasl_password: str = field(default="", repr=False)
    sasl_mechanism: str = "SCRAM-SHA-512"


@dataclass
class S3FileSource:
    """Nguồn file do bên ngoài đẩy vào S3, quét theo prefix (xử lý từng file qua Lambda là `sourcing/lambda_handler.py`)."""

    bucket: str
    prefix: str
    file_format: str = "json"  # json | ndjson | csv
    csv_delimiter: str = ","
    compression: str = "none"  # none | gzip (đuôi .gz luôn được giải nén)
    encoding: str = "utf-8-sig"  # -sig: bỏ BOM của file xuất từ Excel
    # CSV nhiều đoạn: dòng có ô đầu trùng tên cột đầu là header mới (CNB)
    csv_repeated_header: bool = False
    # Số bản ghi mỗi lô. File được đọc THEO LUỒNG, không nạp cả file vào RAM.
    batch_size: int = 10_000
    max_files_per_run: int = 500
    # CHỈ engine spark, CSV: đặt tên cột THEO VỊ TRÍ, bỏ tên trong header. Dùng khi
    # header có tên trùng (IBM AML gốc có hai cột "Account") hoặc tên khó dùng.
    column_names: List[str] = field(default_factory=list)


@dataclass
class HttpFileSource:
    """File tải qua HTTP(S) theo `urls` tĩnh hoặc `index_url`; CDC1 mốc là KHOÁ file cuối đã nạp (`_file_key`)."""

    urls: Dict[str, str] = field(default_factory=dict)
    index_url: str = ""
    index_follow: List[str] = field(default_factory=list)
    files_path: str = ""
    file_format: str = "csv"  # csv | ndjson | json | xlsx | parquet
    csv_delimiter: str = ","
    # auto (theo đuôi .gz) | none | gzip | zip | tar.gz
    # zip / tar.gz: mỗi URL là MỘT archive, đọc các member khớp archive_members.
    compression: str = "auto"
    # fnmatch trên đường dẫn trong archive; zip lồng zip dùng "!":
    #   "bank-additional.zip!bank-additional/bank-additional-full.csv"
    archive_members: List[str] = field(default_factory=list)
    encoding: str = "utf-8-sig"
    csv_repeated_header: bool = False
    headers: Dict[str, str] = field(default_factory=dict)
    timeout_seconds: int = 120
    batch_size: int = 10_000
    max_files_per_run: int = 50
    # Nguồn chỉ giữ N phiên bản gần nhất: mốc cũ hơn bản cũ nhất còn lại = đã MẤT delta -> báo lỗi.
    require_contiguous: bool = False


@dataclass
class OneDriveSource:
    """File người dùng upload lên MỘT thư mục OneDrive cá nhân (Graph, refresh token trong Secrets Manager); CDC1 mốc = `<lastModified>|<đường dẫn>`."""

    secret_name: str
    # Đường dẫn thư mục từ gốc OneDrive; so khớp tên theo Unicode NFC, không phân biệt hoa thường.
    folder_path: str = ""
    # HOẶC ID thư mục (ưu tiên, tham số `resid=` của link chia sẻ): đổi tên/di chuyển thư mục vẫn đọc đúng.
    folder_id: str = ""
    file_format: str = "csv"  # csv | ndjson | json | xlsx
    # Mẫu tên file (fnmatch, không phân biệt hoa thường), vd "*.xlsx"
    name_pattern: str = "*"
    recursive: bool = False
    csv_delimiter: str = ","
    compression: str = "auto"  # auto (theo đuôi .gz) | none | gzip
    encoding: str = "utf-8-sig"
    csv_repeated_header: bool = False
    sheet: str = ""  # xlsx: rỗng = sheet đầu tiên
    header_row: int = 1  # xlsx: dòng chứa tên cột (đếm từ 1)
    # Bỏ qua file vừa sửa trong N giây: người dùng còn đang upload/sửa trên web
    # thì lần chạy sau mới nạp, không nạp nửa chừng.
    min_age_seconds: int = 300
    timeout_seconds: int = 120
    batch_size: int = 10_000
    max_files_per_run: int = 100
    # File lon hon thi dung ngay, bao ro (job src-shell timeout 15 phut, tai tu OneDrive ca nhan cham).
    # File lon: chep vao landing/_inbox/ va nap bang entry s3file / src-spark.
    max_file_mb: int = 200


@dataclass
class CdcConfig:
    mode: CdcMode = CdcMode.CDC1
    # CDC1: cột dùng làm mốc. Với Kafka thì bỏ trống (dùng offset).
    watermark_column: Optional[str] = None
    # Kiểu mốc, quyết định cách so sánh và cách tuần tự hoá checkpoint
    watermark_type: str = "timestamp"  # timestamp | int | string
    # Lùi lại một khoảng khi so sánh, để bắt bản ghi đến muộn.
    # 0 = so sánh đúng bằng checkpoint.
    lookback_seconds: int = 0
    # Mốc khởi tạo cho lần chạy đầu tiên khi chưa có checkpoint
    initial_watermark: Optional[str] = None


@dataclass
class TargetConfig:
    """Nơi ghi tầng raw (tài liệu thiết kế gọi là `landing/`, giữ prefix `landing/`)."""

    prefix: str = "landing"
    dataset: str = ""  # mặc định lấy theo tên job
    # Partition theo ngày chạy. Với CDC5 thì partition này bị ghi đè mỗi lần.
    partition_format: str = "ingest_date=%Y-%m-%d"
    # NDJSON nén gzip: không cần pyarrow, giữ nguyên hình dạng dữ liệu nguồn,
    # và job bronze_ingest đã đọc JSON sẵn. Tầng raw không nên áp schema.
    file_format: str = "ndjson.gz"
    # Writer gom bản ghi QUA CÁC LÔ rồi mới cắt file, theo ngưỡng nào chạm trước.
    # Tránh "small files": JDBC đọc lô 5.000 dòng không còn sinh 200 file nhỏ.
    max_records_per_file: int = 50_000
    max_file_mb: int = 64  # dung lượng NÉN mỗi file


@dataclass
class ScheduleConfig:
    enabled: bool = False
    # Cú pháp EventBridge: "rate(5 minutes)" hoặc "cron(0 2 * * ? *)"
    expression: str = "rate(1 hour)"


# Glue job DÙNG CHUNG ("profile") do repo hạ tầng tạo (src-shell, src-vpc, src-spark; edge = chạy trên máy nguồn EC2, không phải Glue).
# Thêm profile phải làm ở repo hạ tầng TRƯỚC; tên lạ bị chặn ngay lúc nạp entry.
PROFILES = ("src-shell", "src-vpc", "src-spark", "edge")
SPARK_PROFILES = ("src-spark",)
EDGE_PROFILES = ("edge",)
SPARK_SOURCE_TYPES = ("jdbc", "s3file")
# Profile khai ở đây nhưng repo hạ tầng chưa tạo: entry đang BẬT mà dùng chúng bị
# chặn trong pytest. Xoá tên khỏi tuple này sau khi apply xong ở repo hạ tầng.
PENDING_PROFILES = ("src-vpc",)
DEFAULT_PROFILE = "src-shell"

# Glue sourcing chỉ đọc được secret dưới tiền tố này (IAM repo hạ tầng); chặn sớm trong pytest thay vì AccessDenied lúc chạy.
SECRET_PREFIX = "fingraph/src/"


# Cỡ máy spark truyền theo TỪNG lần chạy cho Glue job dùng chung src-spark (S ~1-5tr dòng, M ~5-50tr, L ~50-200tr, XL khi L thiếu).
SPARK_SIZES: Dict[str, Tuple[str, int]] = {
    "S": ("G.1X", 2),
    "M": ("G.1X", 5),
    "L": ("G.2X", 10),
    "XL": ("G.2X", 20),
}
SPARK_WORKER_TYPES = ("G.1X", "G.2X", "G.4X", "G.8X")
# Trần chống gõ nhầm (200 thay vì 20): vượt trần phải sửa ở đây, có review.
MAX_SPARK_WORKERS = 20


@dataclass
class RuntimeConfig:
    engine: Engine = Engine.PYTHON_SHELL
    timeout_minutes: int = 30
    max_retries: int = 0
    profile: str = DEFAULT_PROFILE
    # Chỉ cho engine SPARK: `size` chọn cỡ trong SPARK_SIZES, worker_type/number_of_workers đè lên; không khai -> mặc định job src-spark.
    size: Optional[str] = None
    worker_type: Optional[str] = None
    number_of_workers: Optional[int] = None
    # CŨ: thư viện theo entry, chỉ còn tác dụng với Glue job theo entry (đang
    # gỡ dần). Glue job profile cài thư viện theo profile, bỏ qua khoá này.
    additional_python_modules: List[str] = field(default_factory=list)

    def glue_capacity(self) -> Optional[Tuple[str, int]]:
        """(WorkerType, NumberOfWorkers) cho lần chạy, hoặc None = mặc định của job."""
        if self.engine is not Engine.SPARK:
            return None
        wt, n = SPARK_SIZES[self.size] if self.size else (None, None)
        wt = self.worker_type or wt
        n = self.number_of_workers or n
        if wt is None and n is None:
            return None
        return wt or "G.1X", n or 2


@dataclass
class SparkOptions:
    """Tinh chỉnh đọc/ghi cho engine spark (khối `spark:` của entry); mọi khoá tuỳ chọn, chỉ khai khi đã đo."""

    # spark.sql.files.maxPartitionBytes: mỗi task đọc tối đa N MB của file KHÔNG nén.
    # File .gz không chia được: một file = một task, bất kể giá trị này.
    max_partition_mb: int = 128
    # Số file đầu ra. 0 = tự tính ceil(số dòng / target.max_records_per_file), để
    # không sinh hàng trăm file nhỏ (một partition một file) hay một file khổng lồ.
    output_files: int = 0
    # Lấy mẫu TẤT ĐỊNH theo xxhash64 của `keys` (cùng khoá -> cùng quyết định ở mọi bảng), vd {keys: [from_account, to_account], keep_pct: 25}.
    sample: Dict[str, Any] = field(default_factory=dict)
    # Chỉ giữ các cột này (sau khi đặt tên). Rỗng = giữ hết.
    select: List[str] = field(default_factory=list)
    # spark.sql.* đặt lúc chạy, vd {"spark.sql.shuffle.partitions": "64"}.
    conf: Dict[str, str] = field(default_factory=dict)


@dataclass
class SourceConfig:
    name: str
    source_type: SourceType
    description: str = ""
    enabled: bool = True
    owner: str = ""
    cdc: CdcConfig = field(default_factory=CdcConfig)
    target: TargetConfig = field(default_factory=TargetConfig)
    schedule: ScheduleConfig = field(default_factory=ScheduleConfig)
    runtime: RuntimeConfig = field(default_factory=RuntimeConfig)
    api: Optional[ApiSource] = None
    jdbc: Optional[JdbcSource] = None
    kafka: Optional[KafkaSource] = None
    s3file: Optional[S3FileSource] = None
    httpfile: Optional[HttpFileSource] = None
    onedrive: Optional[OneDriveSource] = None
    spark: SparkOptions = field(default_factory=SparkOptions)

    @property
    def dataset(self) -> str:
        return self.target.dataset or self.name

    @property
    def raw_path(self) -> str:
        """Tiền tố S3 của dataset, chưa gồm partition."""
        return f"{self.target.prefix.rstrip('/')}/{self.dataset}"


class ConfigError(ValueError):
    """Entry sai — dừng ngay lúc nạp, không để job chạy rồi hỏng giữa chừng."""


def _enum(cls, value, field_name: str, name: str):
    try:
        return cls(value)
    except ValueError:
        allowed = ", ".join(m.value for m in cls)
        raise ConfigError(
            f"[{name}] {field_name} = {value!r} khong hop le. Cho phep: {allowed}"
        ) from None


def _build_source_block(raw: Dict[str, Any], stype: SourceType, name: str): 
    """Dựng khối cấu hình riêng của từng loại nguồn, báo lỗi thiếu khoá kèm tên job."""
    block = raw.get(stype.value) or {}
    klass = {
        SourceType.API: ApiSource,
        SourceType.JDBC: JdbcSource,
        SourceType.KAFKA: KafkaSource,
        SourceType.S3FILE: S3FileSource,
        SourceType.HTTPFILE: HttpFileSource,
        SourceType.ONEDRIVE: OneDriveSource,
    }[stype]
    try:
        if stype is SourceType.API and block.get("date_window"):
            block = {**block, "date_window": DateWindow(**block["date_window"])}
        return klass(**block)
    except TypeError as e:
        raise ConfigError(f"[{name}] khoi '{stype.value}' sai: {e}") from None


def _expand_env(node: Any) -> Any:
    """Thay ${BIEN} bằng biến môi trường, đệ quy; biến chưa đặt thì giữ nguyên `${TEN}` để lỗi dễ nhận ra."""
    if isinstance(node, str):
        if "${" not in node:
            return node
        out = node
        for key, val in os.environ.items():
            out = out.replace("${" + key + "}", val)
        return out
    if isinstance(node, dict):
        return {k: _expand_env(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_expand_env(v) for v in node]
    return node


def load_config(path: str) -> SourceConfig:
    """Nạp entry từ file YAML — dùng khi chạy tay và trong CI."""
    # Import tai cho: Glue doc cau hinh tu DynamoDB, khong can YAML, va
    # runtime Python Shell khong bao dam co PyYAML.
    import yaml

    with open(path, "r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    return from_dict(raw, default_name=os.path.splitext(os.path.basename(path))[0])


def from_dict(raw: Dict[str, Any], default_name: str = "") -> SourceConfig:
    """Dựng cấu hình từ dict (file YAML hoặc item DynamoDB) qua chung một bộ kiểm tra."""
    raw = _expand_env(raw)
    name = raw.get("name") or default_name

    if "source_type" not in raw:
        raise ConfigError(f"[{name}] thieu 'source_type'")
    stype = _enum(SourceType, raw["source_type"], "source_type", name)

    cdc_raw = raw.get("cdc") or {}
    cdc = CdcConfig(
        mode=_enum(CdcMode, cdc_raw.get("mode", "cdc1"), "cdc.mode", name),
        watermark_column=cdc_raw.get("watermark_column"),
        watermark_type=cdc_raw.get("watermark_type", "timestamp"),
        lookback_seconds=int(cdc_raw.get("lookback_seconds", 0)),
        initial_watermark=cdc_raw.get("initial_watermark"),
    )

    runtime_raw = raw.get("runtime") or {}
    runtime = RuntimeConfig(
        engine=_enum(Engine, runtime_raw.get("engine", "python_shell"),
                     "runtime.engine", name),
        timeout_minutes=int(runtime_raw.get("timeout_minutes", 30)),
        max_retries=int(runtime_raw.get("max_retries", 0)),
        profile=str(runtime_raw.get("profile", DEFAULT_PROFILE)),
        size=runtime_raw.get("size"),
        worker_type=runtime_raw.get("worker_type"),
        number_of_workers=(int(runtime_raw["number_of_workers"])
                           if runtime_raw.get("number_of_workers") is not None else None),
        additional_python_modules=list(runtime_raw.get("additional_python_modules", [])),
    )

    cfg = SourceConfig(
        name=name,
        source_type=stype,
        description=raw.get("description", ""),
        enabled=bool(raw.get("enabled", True)),
        owner=raw.get("owner", ""),
        cdc=cdc,
        target=TargetConfig(**(raw.get("target") or {})),
        schedule=ScheduleConfig(**(raw.get("schedule") or {})),
        runtime=runtime,
    )
    try:
        cfg.spark = SparkOptions(**(raw.get("spark") or {}))
    except TypeError as e:
        raise ConfigError(f"[{name}] khoi 'spark' sai: {e}") from None
    setattr(cfg, stype.value, _build_source_block(raw, stype, name))

    _validate(cfg)
    return cfg


FILE_FORMATS = ("csv", "ndjson", "json", "xlsx", "parquet")
ARCHIVES = ("zip", "tar.gz")


def _validate_jdbc(cfg: SourceConfig) -> None:
    """Kiểm tra SQL của entry lúc nạp: CDC1 phải lọc `:watermark`, CDC5 không được có `:watermark`, cùng các ràng buộc chunk/parallel."""
    from .sqltemplate import BUILTIN_PARAMS, check_select, referenced_params

    n, j = cfg.name, cfg.jdbc
    ok, why = check_select(j.query or "")
    if not ok:
        raise ConfigError(f"[{n}] jdbc.query: {why}")
    if j.driver not in ("postgresql", "mysql"):
        raise ConfigError(f"[{n}] jdbc.driver = {j.driver!r} khong ho tro (postgresql | mysql).")

    clash = set(j.params) & set(BUILTIN_PARAMS)
    if clash:
        raise ConfigError(f"[{n}] jdbc.params khong duoc dat ten trung tham so co san: {sorted(clash)}")
    used = referenced_params(j.query)
    unknown = used - set(BUILTIN_PARAMS) - set(j.params)
    if unknown:
        raise ConfigError(
            f"[{n}] jdbc.query dung tham so chua khai: {sorted(':' + u for u in unknown)}. "
            f"Them vao jdbc.params, hoac dung :watermark / :chunk_size / :run_ts."
        )

    if cfg.cdc.mode is CdcMode.CDC1:
        if "watermark" not in used:
            raise ConfigError(
                f"[{n}] cdc1 nhung jdbc.query khong loc theo :watermark — moi lan chay se "
                f"keo lai toan bo. Them `WHERE {cfg.cdc.watermark_column} > :watermark`."
            )
        if cfg.cdc.initial_watermark is None:
            raise ConfigError(
                f"[{n}] cdc1 + jdbc can cdc.initial_watermark (gia tri :watermark cho lan "
                f"chay dau, vd '0' hoac '1970-01-01T00:00:00+00:00')."
            )
    elif "watermark" in used:
        raise ConfigError(f"[{n}] cdc5 khong co moc: bo :watermark khoi jdbc.query.")

    if j.chunk_size > 0:
        if cfg.cdc.mode is not CdcMode.CDC1 or cfg.cdc.watermark_type != "int":
            raise ConfigError(
                f"[{n}] jdbc.chunk_size can cdc1 + watermark_type int: chia khuc theo keyset "
                f"chi dung khi cot moc DUY NHAT va tang dan (timestamp trung nhau se mat dong)."
            )
        if "chunk_size" not in used:
            raise ConfigError(f"[{n}] jdbc.chunk_size > 0 nhung query thieu `LIMIT :chunk_size`.")
    elif "chunk_size" in used:
        raise ConfigError(f"[{n}] query dung :chunk_size nhung jdbc.chunk_size = 0.")
    if j.fetch_size < 1:
        raise ConfigError(f"[{n}] jdbc.fetch_size phai >= 1.")

    if j.parallel:
        if cfg.runtime.engine is not Engine.SPARK:
            raise ConfigError(f"[{n}] jdbc.parallel chi dung voi runtime.engine: spark (profile src-spark).")
        p = j.parallel
        unknown_keys = set(p) - {"column", "num_partitions", "rows_per_partition", "max_partitions",
                                 "lower_bound", "upper_bound", "predicates"}
        if unknown_keys:
            raise ConfigError(f"[{n}] jdbc.parallel co khoa la: {sorted(unknown_keys)}")
        if bool(p.get("column")) == bool(p.get("predicates")):
            raise ConfigError(f"[{n}] jdbc.parallel: khai MOT trong hai: 'column' (chia khoang so) "
                              f"hoac 'predicates' (danh sach dieu kien WHERE).")
        if p.get("predicates"):
            preds = p["predicates"]
            if not isinstance(preds, list) or not all(isinstance(x, str) and x.strip() for x in preds):
                raise ConfigError(f"[{n}] jdbc.parallel.predicates phai la danh sach chuoi khac rong.")
            extra = set(p) & {"num_partitions", "rows_per_partition", "max_partitions",
                              "lower_bound", "upper_bound"}
            if extra:
                raise ConfigError(f"[{n}] jdbc.parallel.predicates khong dung cung {sorted(extra)} "
                                  f"(so partition = so dieu kien).")
        if "num_partitions" in p and "rows_per_partition" in p:
            raise ConfigError(f"[{n}] jdbc.parallel: khai num_partitions HOAC rows_per_partition.")
        if int(p.get("num_partitions", 8)) < 1:
            raise ConfigError(f"[{n}] jdbc.parallel.num_partitions phai >= 1.")
        if "rows_per_partition" in p and int(p["rows_per_partition"]) < 1_000:
            raise ConfigError(f"[{n}] jdbc.parallel.rows_per_partition qua nho (< 1000): moi partition "
                              f"la mot ket noi + mot truy van toi DB nguon.")
        if int(p.get("max_partitions", 16)) < 1:
            raise ConfigError(f"[{n}] jdbc.parallel.max_partitions phai >= 1.")
        if ("lower_bound" in p) != ("upper_bound" in p):
            raise ConfigError(f"[{n}] jdbc.parallel: khai CA lower_bound va upper_bound, hoac bo ca hai.")
        if "rows_per_partition" in p and "lower_bound" in p:
            raise ConfigError(f"[{n}] jdbc.parallel.rows_per_partition can dem dong tren query: "
                              f"bo lower_bound/upper_bound.")
    if cfg.runtime.engine is Engine.SPARK and j.chunk_size > 0:
        raise ConfigError(f"[{n}] engine spark khong dung jdbc.chunk_size: dung jdbc.parallel.")


SPARK_S3_FORMATS = ("csv", "ndjson", "json", "parquet")


def _validate_spark(cfg: SourceConfig) -> None:
    """Khối `spark:`, cỡ máy và những gì chỉ engine spark mới hiểu."""
    n, rt, sp = cfg.name, cfg.runtime, cfg.spark
    is_spark = rt.engine is Engine.SPARK

    if not is_spark:
        if rt.size or rt.worker_type or rt.number_of_workers:
            raise ConfigError(f"[{n}] runtime.size/worker_type/number_of_workers chi dung voi engine spark "
                              f"(Python Shell co dinh 0,0625 DPU).")
        if sp != SparkOptions():
            raise ConfigError(f"[{n}] khoi 'spark' chi dung voi runtime.engine: spark.")
        if cfg.s3file is not None and cfg.s3file.column_names:
            raise ConfigError(f"[{n}] s3file.column_names hien chi dung voi engine spark.")
        return

    if rt.size is not None and rt.size not in SPARK_SIZES:
        raise ConfigError(f"[{n}] runtime.size = {rt.size!r} khong co. Cho phep: {', '.join(SPARK_SIZES)}")
    if rt.worker_type is not None and rt.worker_type not in SPARK_WORKER_TYPES:
        raise ConfigError(f"[{n}] runtime.worker_type = {rt.worker_type!r} khong ho tro "
                          f"({', '.join(SPARK_WORKER_TYPES)}).")
    cap = rt.glue_capacity()
    if cap and not 2 <= cap[1] <= MAX_SPARK_WORKERS:
        raise ConfigError(f"[{n}] so worker = {cap[1]} ngoai [2, {MAX_SPARK_WORKERS}] "
                          f"(1 worker la driver; tran chong go nham, sua MAX_SPARK_WORKERS neu that can).")

    if sp.max_partition_mb < 16:
        raise ConfigError(f"[{n}] spark.max_partition_mb phai >= 16.")
    if sp.output_files < 0:
        raise ConfigError(f"[{n}] spark.output_files phai >= 0 (0 = tu tinh).")
    if sp.sample:
        if set(sp.sample) - {"keys", "keep_pct"}:
            raise ConfigError(f"[{n}] spark.sample chi co 'keys' va 'keep_pct'.")
        keys, pct = sp.sample.get("keys"), sp.sample.get("keep_pct")
        if not isinstance(keys, list) or not keys:
            raise ConfigError(f"[{n}] spark.sample.keys phai la danh sach cot khac rong.")
        if not isinstance(pct, (int, float)) or not 0 < pct < 100:
            raise ConfigError(f"[{n}] spark.sample.keep_pct phai trong (0, 100).")
    bad_conf = [k for k in sp.conf if not str(k).startswith("spark.sql.")]
    if bad_conf:
        raise ConfigError(f"[{n}] spark.conf chi nhan khoa spark.sql.* (dat duoc luc chay): {bad_conf}. "
                          f"Cau hinh cap executor thuoc ve Glue job (--conf o repo ha tang).")

    if cfg.s3file is not None:
        s = cfg.s3file
        if s.file_format not in SPARK_S3_FORMATS:
            raise ConfigError(f"[{n}] s3file tren spark chua ho tro {s.file_format!r} "
                              f"(co: {', '.join(SPARK_S3_FORMATS)}).")
        if s.column_names and s.file_format != "csv":
            raise ConfigError(f"[{n}] s3file.column_names chi dung voi csv.")
        if cfg.cdc.mode is CdcMode.CDC1 and cfg.cdc.watermark_column != "_s3_key":
            raise ConfigError(f"[{n}] s3file tren spark, cdc1: moc la khoa S3 cua file cuoi "
                              f"(cdc.watermark_column: _s3_key, watermark_type: string).")
        if s.csv_repeated_header:
            raise ConfigError(f"[{n}] csv_repeated_header chua ho tro tren spark: dung src-shell.")


def _validate(cfg: SourceConfig) -> None:
    n = cfg.name

    if cfg.cdc.mode is CdcMode.CDC1:
        # Kafka dùng offset làm mốc nên không cần cột; các nguồn khác thì cần.
        if cfg.source_type is not SourceType.KAFKA and not cfg.cdc.watermark_column:
            raise ConfigError(
                f"[{n}] cdc.mode=cdc1 nhung thieu cdc.watermark_column. "
                f"Khong co cot moc thi khong biet lan truoc keo toi dau — "
                f"dung cdc5 (full snapshot) neu nguon that su khong co cot nao."
            )
    else:
        # CDC5 ghi đè toàn bộ; khai watermark_column ở đây là hiểu nhầm chế độ.
        if cfg.cdc.watermark_column:
            raise ConfigError(
                f"[{n}] cdc.mode=cdc5 (full snapshot) khong dung watermark_column. "
                f"Bo khoa nay, hoac doi sang cdc1."
            )

    if cfg.jdbc is not None:
        _validate_jdbc(cfg)
    if cfg.api is not None and cfg.api.date_window is not None:
        if cfg.cdc.mode is not CdcMode.CDC1:
            raise ConfigError(f"[{n}] api.date_window chi dung voi cdc1 (moc la ngay da goi).")
        if cfg.api.date_window.step_days < 1 or cfg.api.date_window.max_windows < 1:
            raise ConfigError(f"[{n}] api.date_window: step_days va max_windows phai >= 1.")
        if not cfg.cdc.initial_watermark:
            raise ConfigError(
                f"[{n}] api.date_window can cdc.initial_watermark (ngay bat dau, YYYY-MM-DD)."
            )
    for block in (cfg.s3file, cfg.httpfile, cfg.onedrive):
        if block is not None and block.file_format not in FILE_FORMATS:
            raise ConfigError(
                f"[{n}] file_format = {block.file_format!r} khong ho tro. "
                f"Cho phep: {', '.join(FILE_FORMATS)}"
            )
    if cfg.httpfile is not None:
        h = cfg.httpfile
        if bool(h.urls) == bool(h.index_url):
            raise ConfigError(f"[{n}] httpfile: khai MOT trong hai: urls hoac index_url.")
        if h.index_url and not h.files_path:
            raise ConfigError(f"[{n}] httpfile.index_url can files_path (duong toi danh sach file).")
        if h.compression not in ("auto", "none", "gzip") + ARCHIVES:
            raise ConfigError(f"[{n}] httpfile.compression = {h.compression!r} khong ho tro.")
        if (h.compression in ARCHIVES) != bool(h.archive_members):
            raise ConfigError(f"[{n}] httpfile: compression zip/tar.gz <-> can archive_members (va nguoc lai).")
    if cfg.onedrive is not None:
        o = cfg.onedrive
        if bool(o.folder_path.strip("/")) == bool(o.folder_id.strip()):
            raise ConfigError(f"[{n}] onedrive: khai MOT trong hai folder_path hoac folder_id "
                              f"(khong doc ca goc OneDrive).")
        if o.header_row < 1 or o.min_age_seconds < 0:
            raise ConfigError(f"[{n}] onedrive: header_row >= 1, min_age_seconds >= 0.")
        if o.file_format == "xlsx" and o.compression == "gzip":
            raise ConfigError(f"[{n}] onedrive: xlsx da la file nen, khong dung compression gzip.")

    is_spark = cfg.runtime.engine is Engine.SPARK
    if is_spark != (cfg.runtime.profile in SPARK_PROFILES):
        raise ConfigError(
            f"[{n}] runtime.engine = {cfg.runtime.engine.value} khong khop profile "
            f"{cfg.runtime.profile!r}: engine spark <-> profile {'/'.join(SPARK_PROFILES)}."
        )
    if is_spark and cfg.source_type.value not in SPARK_SOURCE_TYPES:
        raise ConfigError(
            f"[{n}] engine spark chua ho tro source_type {cfg.source_type.value!r} "
            f"(co: {', '.join(SPARK_SOURCE_TYPES)})."
        )
    if cfg.runtime.profile in EDGE_PROFILES:
        if cfg.source_type is not SourceType.KAFKA:
            raise ConfigError(f"[{n}] profile edge hien chi cho source_type kafka.")
        if cfg.schedule.enabled:
            raise ConfigError(
                f"[{n}] profile edge: lich chay la systemd timer tren may nguon (kafka-sink.sh), "
                f"de schedule.enabled: false — EventBridge se goi Glue job khong ton tai."
            )
    _validate_spark(cfg)

    if cfg.runtime.profile not in PROFILES:
        raise ConfigError(
            f"[{n}] runtime.profile = {cfg.runtime.profile!r} khong co. "
            f"Profile hien co: {', '.join(PROFILES)} (them profile o repo ha tang truoc)."
        )
    if cfg.enabled and cfg.runtime.profile in PENDING_PROFILES:
        raise ConfigError(
            f"[{n}] profile {cfg.runtime.profile!r} chua duoc repo ha tang tao: de "
            f"enabled: false cho toi khi apply xong (roi xoa ten khoi PENDING_PROFILES)."
        )

    secret = ((cfg.api and cfg.api.secret_name) or (cfg.jdbc and cfg.jdbc.secret_name)
              or (cfg.onedrive and cfg.onedrive.secret_name))
    if secret and not secret.startswith(SECRET_PREFIX):
        raise ConfigError(
            f"[{n}] secret_name = {secret!r} nam ngoai '{SECRET_PREFIX}'. "
            f"Glue sourcing chi duoc doc secret duoi tien to nay."
        )

    if cfg.target.file_format not in ("ndjson.gz", "ndjson"):
        raise ConfigError(
            f"[{n}] target.file_format = {cfg.target.file_format!r} chua ho tro. "
            f"Tang raw chi ghi ndjson/ndjson.gz — khong ap schema o tang nay."
        )


# ---------- Override và snapshot: dùng khi orchestrator kích một lần chạy ----------

# Khoá không cho override: đổi chúng thì không còn là "job này với tham số khác" (lệch Glue job / do Terraform quyết định).
OVERRIDE_FORBIDDEN = ("name", "source_type", "enabled", "runtime", "schedule")
# Ngoại lệ trong `runtime`: cỡ máy chỉ đổi TỐC ĐỘ, không đổi dữ liệu, nên kích tay
# một lần với cỡ lớn hơn (`{"runtime.size": "L"}`) không bị coi là override dữ liệu.
CAPACITY_OVERRIDES = ("runtime.size", "runtime.worker_type", "runtime.number_of_workers")


def apply_overrides(raw: Dict[str, Any], overrides: Dict[str, Any]) -> Dict[str, Any]:
    """Ghi đè cấu hình theo đường dẫn chấm ({"api.max_pages": 1}), trả bản sao; kiểm tra để from_dict() lo."""
    import copy

    out = copy.deepcopy(raw)
    for path, value in (overrides or {}).items():
        parts = [p for p in str(path).split(".") if p]
        if not parts:
            raise ConfigError(f"override rong: {path!r}")
        if parts[0] in OVERRIDE_FORBIDDEN and ".".join(parts) not in CAPACITY_OVERRIDES:
            raise ConfigError(
                f"khong override duoc '{path}'. Cam: {', '.join(OVERRIDE_FORBIDDEN)}"
            )
        node = out
        for p in parts[:-1]:
            if not isinstance(node.get(p), dict):
                node[p] = {}
            node = node[p]
        node[parts[-1]] = value
    return out


def encode_snapshot(raw: Dict[str, Any]) -> str:
    """Nén cấu hình thành một tham số Glue: JSON → zlib → base64 url-safe (giới hạn độ dài, tránh ký tự đặc biệt)."""
    import base64
    import json
    import zlib

    payload = json.dumps(raw, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(zlib.compress(payload, 9)).decode("ascii")


def decode_snapshot(value: str) -> Dict[str, Any]:
    import base64
    import json
    import zlib

    return json.loads(zlib.decompress(base64.urlsafe_b64decode(value.encode("ascii"))))


def load_all(directory: str) -> Dict[str, SourceConfig]:
    """Nạp mọi entry trong cây thư mục; bắt buộc tên file duy nhất toàn cây và `name` trùng tên file (Terraform khoá theo basename)."""
    out: Dict[str, SourceConfig] = {}
    seen: Dict[str, str] = {}

    for root, dirs, files in os.walk(directory):
        dirs.sort()
        for fname in sorted(files):
            if not fname.endswith((".yml", ".yaml")):
                continue
            path = os.path.join(root, fname)
            stem = os.path.splitext(fname)[0]
            cfg = load_config(path)

            if cfg.name != stem:
                raise ConfigError(
                    f"[{cfg.name}] khoa 'name' khong trung ten file {fname!r}. "
                    f"Terraform lay ten job tu TEN FILE, nen hai thu nay lech "
                    f"nhau se tao job chay bang cau hinh cua job khac."
                )
            if cfg.name in out:
                raise ConfigError(
                    f"Trung ten job: {cfg.name} — {path} va {seen[cfg.name]}. "
                    f"Ten file phai duy nhat tren toan bo cay thu muc."
                )

            seen[cfg.name] = path
            out[cfg.name] = cfg

    return out
