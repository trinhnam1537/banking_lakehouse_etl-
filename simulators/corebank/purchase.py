"""Hành vi MUA SẢN PHẨM của khách hiện hữu: khép vòng phản hồi của hệ gợi ý (docs/KE-HOACH-HOAN-THIEN.md P1-6).

Trước đây simulator chỉ sinh giao dịch và khách mới, không ai mua vay / thẻ, nên tháng live không có nhãn và không đo
được tác động của gợi ý. Module này thêm:

  1. XU HƯỚNG MUA ẨN ("sự thật" của thế giới giả lập, hệ gợi ý KHÔNG biết): xác suất mua mỗi tháng của khách với sản
     phẩm chưa giữ = tỉ lệ nền × exp(hệ số · đặc trưng chuẩn hoá). Tỉ lệ nền lấy theo lịch sử Berka (vay ~1%/tháng,
     thẻ classic ~1,5%, junior ~0,3%, vàng ~0,3%); hệ số dựa trên số dư, thu nhập, tuổi.
  2. HIỆU ỨNG ĐƯỢC CHÀO: nếu khách đang được chào sản phẩm (danh sách chào do hệ gợi ý xuất ra S3, có nhóm A/B), xác
     suất nhân (1 + UPLIFT × hệ số vị trí). Vị trí 1 / 2 / 3 = 1,0 / 0,6 / 0,4 (khớp recsys/v2/online.py).
  3. Ghi lượt mua như hệ thống thật: INSERT core.loan / core.card -> sourcing CDC -> silver -> gold
     (corebank_product_event). Kèm bảng kiểm toán core.sim_purchase (sự thật để kiểm chứng phép đo, KHÔNG được
     sourcing đọc: hệ gợi ý chỉ thấy lượt mua qua dữ liệu nghiệp vụ như ngân hàng thật).

Vì biết UPLIFT thật, phép đo A/B trên lake (recsys/v2/online_loop.py) kiểm chứng được: ước lượng có gần sự thật không.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
from typing import Dict, List, Optional, Tuple

PRODUCTS = ("loan", "card_classic", "card_junior", "card_gold")
# (tỉ lệ nền / tháng, hệ số: z_balance, z_income, tuổi trong [25, 55], đã có thẻ)
TRUE_MODEL: Dict[str, Tuple[float, Dict[str, float]]] = {
    "loan":         (0.010, {"balance": -0.3, "income": 0.6, "mid_age": 0.3, "has_card": 0.2}),
    "card_classic": (0.015, {"balance": 0.3, "income": 0.3, "mid_age": 0.1, "has_card": 0.0}),
    "card_junior":  (0.003, {"balance": 0.2, "income": 0.2, "mid_age": 1.0, "has_card": 0.3}),
    "card_gold":    (0.003, {"balance": 1.2, "income": 0.4, "mid_age": 0.2, "has_card": 0.5}),
}
UPLIFT = float(os.environ.get("SIM_OFFER_UPLIFT", "1.5"))      # được chào ở vị trí 1: xác suất ×(1 + 1,5)
POSITION = {1: 1.0, 2: 0.6, 3: 0.4}
OFFER_DAYS = 60                                                 # lời chào hiệu lực 60 ngày kể từ tháng chấm
CARD_TYPE = {"card_classic": "classic", "card_junior": "junior", "card_gold": "gold"}

SQL_AUDIT = """
CREATE TABLE IF NOT EXISTS core.sim_purchase (
  sim_date      date NOT NULL,
  client_id     integer NOT NULL,
  product       text NOT NULL,
  offered       boolean NOT NULL,
  variant       text,
  offer_rank    integer,
  p_base        double precision NOT NULL,
  p_final       double precision NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT clock_timestamp()
)"""


def _bucket_from_env(env_file: str = "/opt/fingraph/.env") -> Optional[str]:
    """S3_BUCKET từ môi trường; trên EC2 script systemd chỉ `source` .env (không export) nên đọc thẳng file.
    Sửa ở đây thay vì sửa user_data: máy Kafka có user_data_replace_on_change, đổi script = dựng lại máy (mất DB)."""
    if os.environ.get("S3_BUCKET"):
        return os.environ["S3_BUCKET"]
    try:
        for line in open(env_file, encoding="utf-8"):
            k, _, v = line.strip().partition("=")
            if k == "S3_BUCKET" and v:
                return v.strip().strip('"').strip("'")
    except OSError:
        pass
    return None


def load_offers(bucket: Optional[str] = None, key: str = "track-a/gold/_exports/reco_offers/corebank/latest.json",
                path: Optional[str] = None) -> dict:
    """Danh sách chào hiện hành do hệ gợi ý xuất (recsys/v2/serve.export_offers). Không có thì {} (không ai được chào)."""
    try:
        if path:
            raw = open(path, encoding="utf-8").read()
        else:
            import boto3

            raw = boto3.client("s3").get_object(Bucket=bucket or _bucket_from_env() or os.environ["S3_BUCKET"], Key=key)["Body"].read()
        doc = json.loads(raw)
    except Exception as e:  # noqa: BLE001  (thiếu file / chưa có quyền: chạy như không có lời chào)
        print(f"  purchase: khong doc duoc danh sach chao ({str(e)[:120]}) -> chay khong co hieu ung chao")
        return {}
    start = dt.date.fromisoformat(str(doc["scored_month"])[:10])
    offers = {(str(o["client_id"]), o["product"]): (o["variant"], int(o["rank"])) for o in doc.get("offers", [])}
    return {"start": start, "end": start + dt.timedelta(days=OFFER_DAYS), "offers": offers,
            "model_version": doc.get("model_version", "")}


def _z(v: float, mean: float, sd: float) -> float:
    return max(-3.0, min(3.0, (v - mean) / sd)) if sd > 0 else 0.0


def monthly_prob(product: str, x: Dict[str, float]) -> float:
    base, coef = TRUE_MODEL[product]
    return min(0.5, base * math.exp(sum(coef[k] * x.get(k, 0.0) for k in coef)))


def daily_hazard(p_month: float) -> float:
    return 1.0 - (1.0 - p_month) ** (1.0 / 30.0)


def offer_multiplier(offer: Optional[Tuple[str, int]]) -> float:
    return 1.0 if offer is None else 1.0 + UPLIFT * POSITION.get(offer[1], 0.3)


class Purchases:
    """Gắn vào simulate.Bank: gọi .day(d) sau giao dịch trong ngày."""

    def __init__(self, bank, offers: Optional[dict] = None):
        self.bank, self.cur, self.rng = bank, bank.cur, bank.rng
        self.offers = offers if offers is not None else load_offers()
        self.cur.execute(SQL_AUDIT)
        self._load()

    def _load(self) -> None:
        c = self.cur
        c.execute("""SELECT d.client_id, d.disp_id, d.account_id, cl.birth_date FROM core.disp d
                     JOIN core.client cl USING (client_id) WHERE d.disp_type = 'OWNER' AND cl.status = 'ACTIVE'""")
        self.owner = {r[0]: {"disp": r[1], "account": r[2], "birth": r[3]} for r in c.fetchall()}
        c.execute("""SELECT d.client_id, k.card_type FROM core.card k JOIN core.disp d USING (disp_id)
                     WHERE k.status = 'ACTIVE'""")
        self.cards: Dict[int, set] = {}
        for cid, t in c.fetchall():
            self.cards.setdefault(cid, set()).add(str(t).strip())
        c.execute("SELECT DISTINCT account_id FROM core.loan WHERE status IN ('C', 'D')")
        self.loans = {r[0] for r in c.fetchall()}
        c.execute("SELECT coalesce(max(loan_id), 0) + 1 FROM core.loan")
        self.next_loan = c.fetchone()[0]

    def _features(self, cid: int, d: dt.date, bal_stats, inc_stats) -> Dict[str, float]:
        o = self.owner[cid]
        a = self.bank.acc.get(o["account"], {})
        age = (d - o["birth"]).days / 365.25 if o["birth"] else 40
        income = self.bank.salary.get(a.get("district"), 9000)
        return {"balance": _z(a.get("bal", 0.0), *bal_stats), "income": _z(income, *inc_stats),
                "mid_age": 1.0 if 25 <= age <= 55 else 0.0, "has_card": 1.0 if self.cards.get(cid) else 0.0}

    def held(self, cid: int, product: str) -> bool:
        if product == "loan":
            return self.owner[cid]["account"] in self.loans
        return CARD_TYPE[product] in self.cards.get(cid, set())

    def day(self, d: dt.date) -> int:
        bals = [a["bal"] for a in self.bank.acc.values()]
        incs = list(self.bank.salary.values())
        bal_stats = (sum(bals) / max(len(bals), 1), _sd(bals))
        inc_stats = (sum(incs) / max(len(incs), 1), _sd(incs))
        active = self.offers and self.offers["start"] <= d < self.offers["end"]
        n = 0
        audit: List[tuple] = []
        for cid, o in self.owner.items():
            if o["account"] not in self.bank.acc:
                continue
            x = None
            for p in PRODUCTS:
                if self.held(cid, p):
                    continue
                x = x or self._features(cid, d, bal_stats, inc_stats)
                pb = monthly_prob(p, x)
                offer = self.offers["offers"].get((str(cid), p)) if active else None
                pf = min(0.9, pb * offer_multiplier(offer))
                if self.rng.random() >= daily_hazard(pf):
                    continue
                self._buy(cid, p, d)
                audit.append((d, cid, p, offer is not None, offer[0] if offer else None, offer[1] if offer else None,
                              pb, pf))
                n += 1
        if audit:
            from psycopg2.extras import execute_values

            execute_values(self.cur, """INSERT INTO core.sim_purchase (sim_date, client_id, product, offered, variant,
                                        offer_rank, p_base, p_final) VALUES %s""", audit)
        return n

    def _buy(self, cid: int, product: str, d: dt.date) -> None:
        o = self.owner[cid]
        if product == "loan":
            amount = round(self.rng.lognormvariate(math.log(100_000), 0.6), -2)
            duration = self.rng.choice([12, 24, 36, 48, 60])
            payments = round(amount / duration * 1.08, 2)
            self.cur.execute("""INSERT INTO core.loan (loan_id, account_id, granted_date, amount, duration, payments,
                                status) VALUES (%s,%s,%s,%s,%s,%s,'C')""",
                             (self.next_loan, o["account"], d, amount, duration, payments))
            self.next_loan += 1
            self.loans.add(o["account"])
        else:
            from .seed import luhn_card

            kid = self.bank.next_card
            self.bank.next_card += 1
            self.cur.execute("INSERT INTO core.card (card_id, disp_id, card_type, issued_date, card_number) "
                             "VALUES (%s,%s,%s,%s,%s)", (kid, o["disp"], CARD_TYPE[product], d, luhn_card(kid)))
            self.cards.setdefault(cid, set()).add(CARD_TYPE[product])
            self.bank.acc[o["account"]]["card"] = True


def _sd(v: List[float]) -> float:
    if len(v) < 2:
        return 0.0
    m = sum(v) / len(v)
    return (sum((x - m) ** 2 for x in v) / (len(v) - 1)) ** 0.5
