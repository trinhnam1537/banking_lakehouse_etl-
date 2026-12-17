"""GOLD phát hiện rửa tiền theo kiểu hình đồ thị trên silver_aml.transfer, đánh giá với nhãn IBM (giao dịch + từng kiểu hình).

Bốn luật, mỗi luật xét cửa sổ trượt WINDOW_DAYS ngày, chỉ dùng dữ liệu tới ngày cảnh báo (không nhìn tương lai):
  FAN_OUT         một tài khoản chuyển cho >= FAN_MIN tài khoản khác nhau
  FAN_IN          một tài khoản nhận từ >= FAN_MIN tài khoản khác nhau
  CYCLE           tiền quay về nơi xuất phát sau 2 hoặc 3 bước (u -> v -> u, u -> m -> v -> u)
  SCATTER_GATHER  u chuyển qua >= SG_MIN trung gian khác nhau rồi cùng dồn về v
Ngày cảnh báo liên tiếp của cùng một khoá gộp thành MỘT cảnh báo. CYCLE / SCATTER_GATHER bỏ tài khoản "hub" (> HUB_MAX đối tác
trong một ngày) để phép nối hai bước không nổ. Độ phân giải thời gian là NGÀY: thứ tự trong cùng ngày không xét.
Nhãn (silver_aml.label, laundering_attempt) chỉ dùng để đánh giá, không vào luật."""

from __future__ import annotations

from typing import Dict

from ..common import current, table, write_table
from .card_fraud_eval import _metrics

RULES = ("FAN_OUT", "FAN_IN", "CYCLE", "SCATTER_GATHER")
DEFAULTS = {"WINDOW_DAYS": 3, "FAN_MIN": 5, "SG_MIN": 3, "HUB_MAX": 50}


def params(args: Dict[str, str]) -> Dict[str, int]:
    p = {k: int(args.get(k, v)) for k, v in DEFAULTS.items()}
    if p["WINDOW_DAYS"] < 1 or p["FAN_MIN"] < 2 or p["SG_MIN"] < 2 or p["HUB_MAX"] < 2:
        raise ValueError(f"tham so khong hop le: {p}")
    return p


def _pin(df):
    """Tính ngay và cắt lineage: các bảng trung gian dùng lại nhiều nhánh, không có bước này cây kế hoạch nhân bản tới mức
    driver hết bộ nhớ khi tuần tự hoá task (gặp cả với vài chục dòng). Không chịu lỗi executor: Glue chạy lại cả job."""
    return df.localCheckpoint(eager=True)


def _anchors(F, first, last):
    """Các ngày neo (cuối cửa sổ) từ first tới last, mỗi ngày một dòng."""
    return F.explode(F.sequence(first, last))


def _fan(F, tx, side: str, other: str, w: int, k: int):
    """(day, mem) của FAN_OUT (side=src) / FAN_IN (side=dst): ngày neo d có tài khoản giao dịch và >= k đối tác khác nhau
    trong [d-w+1, d]. mem: giao dịch của tài khoản trong cửa sổ đó."""
    pairs = tx.select(F.col(side).alias("acct"), F.col(other).alias("cp_"), "event_date").distinct()
    cnt = (pairs.select("acct", "cp_", _anchors(F, F.col("event_date"), F.date_add("event_date", w - 1)).alias("alert_date"))
           .groupBy("acct", "alert_date").agg(F.countDistinct("cp_").alias("score"))
           .where(F.col("score") >= k))
    active = pairs.select("acct", F.col("event_date").alias("alert_date")).distinct()
    day = cnt.join(active, ["acct", "alert_date"], "left_semi").withColumn("cp", F.lit(""))
    hit = tx.join(day.select(F.col("acct").alias(side)).distinct(), side, "left_semi")
    mem = (hit.select("txn_id", F.col(side).alias("acct"),
                      _anchors(F, F.col("event_date"), F.date_add("event_date", w - 1)).alias("alert_date"))
           .join(day.select("acct", "alert_date", "cp"), ["acct", "alert_date"]))
    return day, mem


def _edges(F, tx, hub_max: int):
    """Cạnh theo ngày (src, dst, d), bỏ tài khoản có > hub_max đối tác (vào + ra) trong một ngày bất kỳ."""
    deg = (tx.select(F.col("src").alias("acct"), F.col("dst").alias("cp_"), "event_date")
           .unionByName(tx.select(F.col("dst").alias("acct"), F.col("src").alias("cp_"), "event_date"))
           .groupBy("acct", "event_date").agg(F.countDistinct("cp_").alias("deg")))
    hubs = deg.where(F.col("deg") > hub_max).select("acct").distinct()
    ed = tx.select("src", "dst", F.col("event_date").alias("d")).distinct()
    return _pin(ed.join(hubs.withColumnRenamed("acct", "src"), "src", "left_anti")
                .join(hubs.withColumnRenamed("acct", "dst"), "dst", "left_anti")), hubs


def _paths(F, ed, w: int):
    """Đường hai bước u -m-> v (u != v), bước hai không sớm hơn bước một, cả hai trong w ngày."""
    a, b = ed.alias("a"), ed.alias("b")
    return (a.join(b, F.col("a.dst") == F.col("b.src"))
            .where((F.col("a.src") != F.col("b.dst")) & (F.col("b.d") >= F.col("a.d"))
                   & (F.col("b.d") <= F.date_add(F.col("a.d"), w - 1)))
            .select(F.col("a.src").alias("u"), F.col("a.dst").alias("m"), F.col("b.dst").alias("v"),
                    F.col("a.d").alias("d1"), F.col("b.d").alias("d2")))


def _edge_txn(F, tx, e, src: str, dst: str, d: str):
    """Giao dịch của các cạnh-ngày (src, dst, d) trong e; e giữ acct, cp, alert_date."""
    return (e.select("acct", "cp", "alert_date", F.col(src).alias("src"), F.col(dst).alias("dst"), F.col(d).alias("event_date"))
            .join(tx.select("txn_id", "src", "dst", "event_date"), ["src", "dst", "event_date"])
            .select("acct", "cp", "alert_date", "txn_id"))


def _cycle(F, tx, ed, paths, w: int):
    """Cạnh đóng vòng (v -> u, ngày d) khi trước đó trong cửa sổ đã có u -> v (vòng 2) hoặc u -> m -> v (vòng 3).
    Khoá cảnh báo: (acct = v, cp = u), tức cạnh đóng vòng; score = số bước ngắn nhất."""
    a, c = ed.alias("a"), ed.alias("c")
    two = (a.join(c, (F.col("a.src") == F.col("c.dst")) & (F.col("a.dst") == F.col("c.src")))
           .where((F.col("c.d") >= F.col("a.d")) & (F.col("c.d") <= F.date_add(F.col("a.d"), w - 1)))
           .select(F.col("c.src").alias("acct"), F.col("c.dst").alias("cp"), F.col("c.d").alias("alert_date"),
                   F.col("a.src").alias("s1"), F.col("a.dst").alias("t1"), F.col("a.d").alias("d1")))
    p, c3 = paths.alias("p"), ed.alias("c3")
    three = (p.join(c3, (F.col("c3.src") == F.col("p.v")) & (F.col("c3.dst") == F.col("p.u")))
             .where((F.col("c3.d") >= F.col("p.d2")) & (F.col("c3.d") <= F.date_add(F.col("p.d1"), w - 1)))
             .select(F.col("c3.src").alias("acct"), F.col("c3.dst").alias("cp"), F.col("c3.d").alias("alert_date"),
                     "p.u", "p.m", "p.v", "p.d1", "p.d2"))
    day = (two.select("acct", "cp", "alert_date", F.lit(2).alias("score"))
           .unionByName(three.select("acct", "cp", "alert_date", F.lit(3).alias("score")))
           .groupBy("acct", "cp", "alert_date").agg(F.min("score").alias("score")))
    close = day.select("acct", "cp", "alert_date", F.col("acct").alias("s"), F.col("cp").alias("t"), F.col("alert_date").alias("d"))
    mem = (_edge_txn(F, tx, close, "s", "t", "d")
           .unionByName(_edge_txn(F, tx, two, "s1", "t1", "d1"))
           .unionByName(_edge_txn(F, tx, three, "u", "m", "d1"))
           .unionByName(_edge_txn(F, tx, three, "m", "v", "d2")))
    return day, mem


def _scatter_gather(F, tx, paths, w: int, k: int):
    """Ngày neo d (có bước dồn về v trong ngày d): >= k trung gian m khác nhau trên đường u -> m -> v nằm trọn trong [d-w+1, d]."""
    ex = paths.select("u", "m", "v", "d1", "d2", _anchors(F, F.col("d2"), F.date_add("d1", w - 1)).alias("alert_date"))
    cnt = (ex.groupBy("u", "v", "alert_date").agg(F.countDistinct("m").alias("score")).where(F.col("score") >= k))
    gather = paths.select("u", "v", F.col("d2").alias("alert_date")).distinct()
    day = (cnt.join(gather, ["u", "v", "alert_date"], "left_semi")
           .select(F.col("u").alias("acct"), F.col("v").alias("cp"), "alert_date", "score"))
    on = (ex.join(day.select(F.col("acct").alias("u"), F.col("cp").alias("v"), "alert_date"), ["u", "v", "alert_date"])
          .withColumn("acct", F.col("u")).withColumn("cp", F.col("v")))
    mem = _edge_txn(F, tx, on, "u", "m", "d1").unionByName(_edge_txn(F, tx, on, "m", "v", "d2"))
    return day, mem


def _runs(F, rule: str, day, mem, high):
    """Gộp ngày cảnh báo liên tiếp của cùng (acct, cp) thành một cảnh báo (gaps-and-islands). Trả (alerts, members)."""
    from pyspark.sql import Window

    w = Window.partitionBy("acct", "cp").orderBy("alert_date")
    d = _pin(day.withColumn("_g", F.date_sub(F.col("alert_date"), F.row_number().over(w).cast("int"))))
    runs = (d.groupBy("acct", "cp", "_g")
            .agg(F.min("alert_date").alias("alert_from"), F.max("alert_date").alias("alert_date"), F.max("score").alias("score"))
            .withColumn("alert_id", F.substring(F.sha2(F.concat_ws("|", F.lit(rule), "acct", "cp",
                                                                   F.col("alert_from").cast("string")), 256), 1, 16)))
    members = (mem.join(d.select("acct", "cp", "alert_date", "_g"), ["acct", "cp", "alert_date"])
               .join(runs.select("acct", "cp", "_g", "alert_id"), ["acct", "cp", "_g"])
               .select("alert_id", "txn_id").distinct())
    alerts = runs.select(F.lit(rule).alias("rule"), "alert_id", "acct", "cp", "alert_from", "alert_date", "score",
                         F.when(high(F.col("score")), "high").otherwise("medium").alias("severity"))
    return _pin(alerts), _pin(members)


def detect(F, tx, p: Dict[str, int]):
    """(alerts, members) của cả bốn luật. tx cần: txn_id, src, dst, event_date."""
    w = p["WINDOW_DAYS"]
    ed, _ = _edges(F, tx, p["HUB_MAX"])
    paths = _pin(_paths(F, ed, w))
    parts = [
        _runs(F, "FAN_OUT", *_fan(F, tx, "src", "dst", w, p["FAN_MIN"]), lambda s: s >= 2 * p["FAN_MIN"]),
        _runs(F, "FAN_IN", *_fan(F, tx, "dst", "src", w, p["FAN_MIN"]), lambda s: s >= 2 * p["FAN_MIN"]),
        _runs(F, "CYCLE", *_cycle(F, tx, ed, paths, w), lambda s: s >= 2),
        _runs(F, "SCATTER_GATHER", *_scatter_gather(F, tx, paths, w, p["SG_MIN"]), lambda s: s >= 2 * p["SG_MIN"]),
    ]
    alerts, members = parts[0][0], parts[0][1].withColumn("rule", F.lit(RULES[0]))
    for (rule, (a, m)) in zip(RULES[1:], parts[1:]):
        alerts, members = alerts.unionByName(a), members.unionByName(m.withColumn("rule", F.lit(rule)))
    return alerts, members


def _flags(F, ev, members, alerts):
    """Mỗi giao dịch đánh giá một dòng: cờ any / high từng luật + ANY_RULE, MULTI_RULE_2."""
    sev = members.join(alerts.select("alert_id", "severity"), "alert_id")
    agg = [F.max(F.when(F.col("rule") == r, 1).otherwise(0)).alias(r) for r in RULES]
    agg += [F.max(F.when((F.col("rule") == r) & (F.col("severity") == "high"), 1).otherwise(0)).alias(r + "_high") for r in RULES]
    f = sev.groupBy("txn_id").agg(*agg)
    out = ev.join(f, "txn_id", "left").fillna(0, subset=[*RULES, *[r + "_high" for r in RULES]])
    n = sum(F.col(r) for r in RULES)
    return out.withColumn("ANY_RULE", (n >= 1).cast("int")).withColumn("MULTI_RULE_2", (n >= 2).cast("int"))


def _long(F, df, extra):
    parts = []
    for r in RULES:
        parts.append(df.select(*extra, F.lit(r).alias("rule"), F.lit("any").alias("severity"), F.col(r).cast("boolean").alias("pred")))
        parts.append(df.select(*extra, F.lit(r).alias("rule"), F.lit("high").alias("severity"),
                               F.col(r + "_high").cast("boolean").alias("pred")))
    for r in ("ANY_RULE", "MULTI_RULE_2"):
        parts.append(df.select(*extra, F.lit(r).alias("rule"), F.lit("any").alias("severity"), F.col(r).cast("boolean").alias("pred")))
    out = parts[0]
    for x in parts[1:]:
        out = out.unionByName(x)
    return out


def attempts(spark, src: str):
    """(attempt_id, typology, txn_id) hiện hành; một giao dịch có thể thuộc nhiều vụ nên khoá là cả cặp."""
    from pyspark.sql import functions as F

    raw = table(spark, src, "laundering_attempt").withColumn("_k", F.concat_ws("|", "attempt_id", "txn_id"))
    return current(raw, "_k").select("attempt_id", "typology", "txn_id").distinct()


def run(spark, args: Dict[str, str]) -> Dict[str, int]:
    import datetime as dt

    from pyspark.sql import functions as F

    src = args.get("AML_DB", "silver_aml")
    gold = args.get("GOLD_DB", "track_a_gold")
    p = params(args)
    w = p["WINDOW_DAYS"]

    raw = current(table(spark, src, "transfer"), "txn_id")
    tx = (raw.where(~F.coalesce(F.col("is_self_transfer"), F.lit(False)))
          .select("txn_id", "event_ts", "event_date", "from_bank", "from_account", "to_bank", "to_account",
                  "amount_paid", "payment_currency", "payment_format",
                  F.concat_ws(":", "from_bank", "from_account").alias("src"),
                  F.concat_ws(":", "to_bank", "to_account").alias("dst"))
          .cache())
    first, last = tx.agg(F.min("event_date"), F.max("event_date")).first()
    if first is None:
        print(f"  {src}.transfer rong -> bo qua")
        return {}
    labels = (current(table(spark, src, "label"), "txn_id")
              .select("txn_id", F.col("is_laundering").cast("boolean").alias("is_laundering")))
    eval_from = args.get("EVAL_FROM") or str(first + dt.timedelta(days=w - 1))     # cửa sổ đầu chưa đủ w ngày
    eval_to = args.get("EVAL_TO") or str(last)
    print(f"  giao dich {first}..{last}; danh gia {eval_from}..{eval_to}; tham so {p}")

    alerts, members = detect(F, tx, p)
    alerts = alerts.cache()

    # ---------------------------------------------------------------- bảng cảnh báo + giao dịch của từng cảnh báo (cho màn điều tra)
    # Ghi trước rồi đọc lại từ bảng: cắt lineage của bốn luật, các bước sau không tính lại (và kế hoạch truy vấn không phình)
    detail = (members.join(tx, "txn_id").join(labels, "txn_id", "left")
              .select("alert_id", "rule", "txn_id", "event_ts", "event_date", "from_bank", "from_account", "to_bank", "to_account",
                      "amount_paid", "payment_currency", "payment_format", "is_laundering"))
    n_txn = write_table(detail, gold, "aml_alert_txn", partition_by=["rule"],
                        comment="Giao dich thuoc tung canh bao rua tien (man dieu tra); is_laundering chi de doi chieu")
    detail = table(spark, gold, "aml_alert_txn")
    att = attempts(spark, src).cache()
    typ = att.select("txn_id", "typology").distinct()
    stats = (detail.join(typ, "txn_id", "left").groupBy("alert_id")
             .agg(F.count("txn_id").alias("n_txn"),
                  F.countDistinct(F.concat_ws("|", "from_bank", "from_account", "to_bank", "to_account")).alias("n_edges"),
                  F.min("event_ts").alias("first_ts"), F.max("event_ts").alias("last_ts"),
                  F.array_join(F.array_sort(F.collect_set("payment_currency")), ", ").alias("currencies"),
                  F.sum(F.when(F.col("is_laundering"), 1).otherwise(0)).alias("n_laundering"),
                  F.array_join(F.array_sort(F.collect_set("typology")), ", ").alias("typologies")))
    alert_tbl = (alerts.join(stats, "alert_id", "left")
                 .select("alert_id", "rule", "severity", "alert_from", "alert_date",
                         F.split("acct", ":").getItem(0).alias("bank"), F.split("acct", ":").getItem(1).alias("account"),
                         F.when(F.col("cp") != "", F.split("cp", ":").getItem(0)).alias("cp_bank"),
                         F.when(F.col("cp") != "", F.split("cp", ":").getItem(1)).alias("cp_account"),
                         "score", "n_txn", "n_edges", "first_ts", "last_ts", "currencies", "n_laundering", "typologies",
                         *[F.lit(v).alias(k.lower()) for k, v in p.items()]))
    n_alert = write_table(alert_tbl, gold, "aml_alert", comment="Canh bao rua tien theo kieu hinh do thi (luat), moi canh bao mot dong")
    alerts.unpersist()
    alerts = table(spark, gold, "aml_alert").select("alert_id", "rule", "severity", "alert_date")
    members = detail.select("alert_id", "rule", "txn_id")

    # ---------------------------------------------------------------- đánh giá trên giao dịch có nhãn, trong cửa sổ đánh giá
    ev = (tx.where((F.col("event_date") >= F.lit(eval_from)) & (F.col("event_date") <= F.lit(eval_to)))
          .select("txn_id", "event_date").join(labels, "txn_id"))
    fl = _flags(F, ev, members, alerts).cache()
    in_eval = alerts.where((F.col("alert_date") >= F.lit(eval_from)) & (F.col("alert_date") <= F.lit(eval_to)))
    counts = {(r["rule"], r["severity"]): r["count"] for r in in_eval.groupBy("rule", "severity").count().collect()}

    def alerts_for(rule: str, sev: str) -> int:
        """Số cảnh báo trong kỳ: luật tổng hợp tính tổng mọi luật (một cảnh báo có thể chồng lên cảnh báo luật khác)."""
        return sum(c for (r, s), c in counts.items()
                   if (rule in ("ANY_RULE", "MULTI_RULE_2") or r == rule) and (sev == "any" or s == sev))

    summary = (_metrics(F, _long(F, fl, ["is_laundering"]), ["rule", "severity"], "pred", label="is_laundering")
               .withColumnRenamed("n_fraud", "n_laundering"))
    rows = [(r["rule"], r["severity"], alerts_for(r["rule"], r["severity"])) for r in summary.select("rule", "severity").collect()]
    summary = (summary.join(spark.createDataFrame(rows, "rule string, severity string, n_alerts long"), ["rule", "severity"])
               .withColumn("eval_from", F.to_date(F.lit(eval_from))).withColumn("eval_to", F.to_date(F.lit(eval_to))))
    for k, v in p.items():
        summary = summary.withColumn(k.lower(), F.lit(v))

    by_att = (att.join(fl, "txn_id").groupBy("attempt_id", "typology")
              .agg(*[F.max(r).alias(r) for r in (*RULES, "ANY_RULE")]))
    typology = None
    for r in (*RULES, "ANY_RULE"):
        part = (by_att.groupBy("typology").agg(F.count("*").alias("attempts"), F.sum(r).alias("detected"))
                .withColumn("rule", F.lit(r)))
        typology = part if typology is None else typology.unionByName(part)
    typology = (typology.withColumn("recall", F.col("detected") / F.col("attempts"))
                .withColumn("eval_from", F.to_date(F.lit(eval_from))).withColumn("eval_to", F.to_date(F.lit(eval_to))))

    n_sum = write_table(summary, gold, "aml_rule_eval_summary", comment="Precision/recall luat rua tien tren giao dich co nhan IBM")
    n_typ = write_table(typology, gold, "aml_rule_eval_typology", comment="Ty le vu rua tien IBM bi phat hien, theo luat x kieu hinh")
    for r in summary.where(F.col("severity") == "any").orderBy("rule").collect():
        print(f"  {r['rule']:15s} n={r['n']} rua_tien={r['n_laundering']} tp={r['tp']} fp={r['fp']} P={r['precision']} "
              f"R={r['recall']} canh_bao={r['n_alerts']}")
    for x in (fl, att, tx):
        x.unpersist()
    return {"aml_alert": n_alert, "aml_alert_txn": n_txn, "aml_rule_eval_summary": n_sum, "aml_rule_eval_typology": n_typ}
