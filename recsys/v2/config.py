"""Cấu hình nghiệp vụ của hệ gợi ý v2: chi phí liên hệ, chính sách liên hệ, và miền dữ liệu.

DANH MỤC SẢN PHẨM CHÀO (mã, nhãn, lớp ontology, giá trị giả định, lời chào) và LUẬT ĐỦ ĐIỀU KIỆN không còn viết ở
đây: chúng nằm trong ontology (`ontology/fingraph.ttl`, annotation fin:offerCode / fin:assumedValue / fin:pitch và cá
thể fin:EligibilityRule), biên dịch vào `transforms/onto/tbox.json["offers"]`. Một nguồn duy nhất cho hệ gợi ý, portal,
agent và mapping đồ thị (docs/ARCHITECTURE-ROLES.md). Đổi danh mục = sửa TTL + `python -m transforms.onto.tbox`.

Giá trị và chi phí là GIẢ ĐỊNH để tính chỉ số kinh doanh (ROI chiến dịch, giá trị kỳ vọng khi xếp hạng), không phải
số đo (docs/RECSYS-V2.md mục 5).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Dict, List, Tuple

from transforms.onto import tbox as T


@dataclass(frozen=True)
class Product:
    code: str           # mã trong dữ liệu (cột nhãn)
    label_vi: str
    iri: str            # lớp ontology (fin:...)
    value: float        # giá trị kỳ vọng nếu khách nhận (đơn vị tiền tệ của miền, giả định)
    pitch: str = ""     # gợi ý cách nói chuyện cho RM


@dataclass(frozen=True)
class Domain:
    name: str
    products: List[Product]
    label_prefix: str                   # cột nhãn = prefix + code
    currency: str
    contact_cost: float                 # chi phí một lần liên hệ (gọi điện / tin nhắn), giả định
    min_p_show: float = 0.002           # dưới ngưỡng này không gợi ý (gợi ý tồi làm mất niềm tin)
    cooldown_days: Dict[str, int] = field(default_factory=lambda: {"dismiss": 60, "accept": 180, "impression": 0})
    max_contacts_per_month: int = 2     # chính sách liên hệ: tối đa số lần chào một khách / tháng
    rules: Tuple["Rule", ...] = ()      # luật đủ điều kiện (từ ontology), áp SAU mô hình

    @property
    def codes(self) -> List[str]:
        return [p.code for p in self.products]

    @property
    def labels(self) -> List[str]:
        return [self.label_prefix + p.code for p in self.products]

    def product(self, code: str) -> Product:
        return next(p for p in self.products if p.code == code)


MBD = Domain(
    name="mbd",
    products=[Product("1", "Sản phẩm ẩn danh 1", "fin:AnonymousProduct_1", 120.0),
              Product("2", "Sản phẩm ẩn danh 2", "fin:AnonymousProduct_2", 300.0),
              Product("3", "Sản phẩm ẩn danh 3", "fin:AnonymousProduct_3", 150.0),
              Product("4", "Sản phẩm ẩn danh 4", "fin:AnonymousProduct_4", 100.0)],
    label_prefix="t", currency="USD (giả định)", contact_cost=2.0, min_p_show=0.001)

@dataclass(frozen=True)
class Rule:
    """Luật đủ điều kiện từ ontology (cá thể fin:EligibilityRule): `feature` phải nằm trong [min, max]."""
    id: str             # IRI cá thể, vd fin:rule_gold_min_balance
    code: str           # mã sản phẩm áp dụng
    feature: str
    min: float = None
    max: float = None
    text_vi: str = ""

    def passes(self, value) -> bool:
        # Thiếu giá trị = 0, giữ đúng hành vi luật trước 1.1.0 (`r.get(f) or 0`): đặc trưng là số đếm / số dư,
        # thiếu nghĩa là không phát sinh. Tuổi thiếu -> 0 -> trượt khoảng tuổi, như cũ.
        if value is None or (isinstance(value, float) and value != value):
            value = 0.0
        return T.eligible({"min": self.min, "max": self.max}, value)

    @property
    def fn(self) -> Callable[[dict], bool]:
        return lambda r: self.passes(r.get(self.feature))


def offer_products(tbox=None) -> List[Product]:
    """Danh mục sản phẩm chào theo thứ tự fin:offerRank (= chỉ số `product` của model)."""
    return [Product(o["code"], o["label_vi"], o["iri"], o["value"], o["pitch_vi"]) for o in T.offers(tbox)]


def offer_rules(tbox=None) -> Tuple[Rule, ...]:
    return tuple(Rule(r["id"], o["code"], r["feature"], r["min"], r["max"], r["text_vi"])
                 for o in T.offers(tbox) for r in o["rules"])


# Berka và corebank (Berka dời +24 năm + simulator) dùng CÙNG danh mục từ ontology: chỉ gợi ý vay và thẻ. household
# (SIPO) và insurance có nhãn lệch do giai đoạn mở tài khoản (docs/RECSYS.md mục 4.3), nên không có fin:offerCode.
BERKA = Domain(name="berka", products=offer_products(), label_prefix="y_", currency="CZK", contact_cost=60.0,
               min_p_show=0.003, rules=offer_rules())
COREBANK = Domain(name="corebank", products=offer_products(), label_prefix="y_", currency="CZK", contact_cost=60.0,
                  min_p_show=0.003, rules=offer_rules())

DOMAINS = {"mbd": MBD, "berka": BERKA, "corebank": COREBANK}

# Tương thích ngược: (mã, mô tả, hàm) như trước 1.1.0
BERKA_RULES = [(r.code, r.text_vi, r.fn) for r in BERKA.rules]
