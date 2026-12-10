"""Sinh file ĐÚNG định dạng train_ver2.csv (48 cột, đủ lỗi của nguồn) để thử luồng khi chưa có bộ Kaggle.

Số liệu đo trên file này KHÔNG phải kết quả Santander: chỉ dùng cho test / chạy thử.
    python -m simulators.santander.synth --clients 3000 --out data/santander-synthetic/train_ver2.csv"""

from __future__ import annotations

import argparse
import csv
import math
import pathlib
import random

MONTHS = [f"{2015 + i // 12}-{i % 12 + 1:02d}-28" for i in range(17)]
FLAGS = ["ind_ahor_fin_ult1", "ind_aval_fin_ult1", "ind_cco_fin_ult1", "ind_cder_fin_ult1", "ind_cno_fin_ult1",
         "ind_ctju_fin_ult1", "ind_ctma_fin_ult1", "ind_ctop_fin_ult1", "ind_ctpp_fin_ult1", "ind_deco_fin_ult1",
         "ind_deme_fin_ult1", "ind_dela_fin_ult1", "ind_ecue_fin_ult1", "ind_fond_fin_ult1", "ind_hip_fin_ult1",
         "ind_plan_fin_ult1", "ind_pres_fin_ult1", "ind_reca_fin_ult1", "ind_tjcr_fin_ult1", "ind_valo_fin_ult1",
         "ind_viv_fin_ult1", "ind_nomina_ult1", "ind_nom_pens_ult1", "ind_recibo_ult1"]
HEADER = ["fecha_dato", "ncodpers", "ind_empleado", "pais_residencia", "sexo", "age", "fecha_alta", "ind_nuevo",
          "antiguedad", "indrel", "ult_fec_cli_1t", "indrel_1mes", "tiprel_1mes", "indresi", "indext", "conyuemp",
          "canal_entrada", "indfall", "tipodom", "cod_prov", "nomprov", "ind_actividad_cliente", "renta", "segmento",
          *FLAGS]
#               (P thêm nền / tháng, P bỏ / tháng)
RATES = {"ind_cco_fin_ult1": (.02, .01), "ind_ctop_fin_ult1": (.004, .01), "ind_recibo_ult1": (.015, .08),
         "ind_nomina_ult1": (.01, .08), "ind_nom_pens_ult1": (.01, .08), "ind_cno_fin_ult1": (.008, .04),
         "ind_tjcr_fin_ult1": (.008, .12), "ind_ecue_fin_ult1": (.006, .01), "ind_reca_fin_ult1": (.004, .02)}
PROV = [(28, "MADRID"), (8, "BARCELONA"), (15, "CORUÑA, A"), (41, "SEVILLA")]


def rows(clients: int, seed: int = 0):
    """Dòng theo tháng rồi khách, như file gốc. Khách hoạt động thêm nhiều hơn; đã từng giữ thì dễ mở lại."""
    rng = random.Random(seed)
    C = []
    for i in range(clients):
        start = 0 if rng.random() < .75 else rng.randrange(1, 16)
        C.append({"id": 15889 + i * 7, "start": start, "gap": rng.randrange(3, 16) if rng.random() < .03 else None,
                  "age": rng.randrange(18, 90), "active": rng.random() < .5, "sex": rng.choice("HV"),
                  "prov": rng.choice(PROV), "seg": rng.choice(["01 - TOP", "02 - PARTICULARES", "03 - UNIVERSITARIO"]),
                  "renta": None if rng.random() < .2 else round(math.exp(rng.gauss(11.5, .5)), 2),
                  "ch": rng.choice(["KHE", "KAT", "KFC", "KHN"]), "held": {f: rng.random() < .05 for f in FLAGS},
                  "ever": set(), "ten": rng.randrange(0, 200)})
        C[-1]["held"]["ind_cco_fin_ult1"] = rng.random() < .7
    for m, day in enumerate(MONTHS):
        for c in C:
            if m < c["start"]:
                continue
            if m > c["start"]:
                for f in FLAGS:
                    add, drop = RATES.get(f, (.0008, .01))
                    if c["held"][f]:
                        c["ever"].add(f)
                        c["held"][f] = rng.random() >= drop
                    else:
                        p = add * (3 if c["active"] else .3) * (12 if f in c["ever"] else 1)
                        c["held"][f] = rng.random() < min(p, .5)
            if rng.random() < .05:
                c["active"] = not c["active"]
            if c["gap"] == m:                       # vắng đúng một tháng: nhãn tháng trước phải bị bỏ
                continue
            bad = rng.random() < .002               # dòng hỏng hồ sơ của nguồn
            h = [str(int(c["held"][f])) for f in FLAGS]
            if bad:
                h[21] = h[22] = "NA"
            yield [day, c["id"], "" if bad else "N", "" if bad else "ES", "" if bad else c["sex"],
                   " NA" if bad else f"{c['age']:>3}", "" if bad else "2010-03-15", "" if bad else (1 if c["start"] == m else 0),
                   "     NA" if bad else (-999999 if rng.random() < .0005 else f"{c['ten'] + m:>7}"), "" if bad else 1, "",
                   "" if bad else rng.choice(["1", "1.0"]), "" if bad else ("A" if c["active"] else "I"), "" if bad else "S",
                   "" if bad else "N", "", "" if bad else c["ch"], "N", "" if bad else 1, "" if bad else c["prov"][0],
                   "" if bad else c["prov"][1], "" if bad else int(c["active"]),
                   "" if c["renta"] is None else c["renta"], "" if bad else c["seg"], *h]


def write(path, clients: int = 3000, seed: int = 0) -> int:
    path = pathlib.Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        for r in rows(clients, seed):
            w.writerow(r)
            n += 1
    return n


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--out", default="data/santander-synthetic/train_ver2.csv")
    a = ap.parse_args()
    print(f"{write(a.out, a.clients, a.seed):,} dong -> {a.out} (TONG HOP, khong phai du lieu Santander)")
