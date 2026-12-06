# -*- coding: utf-8 -*-
"""EXP-03 (comparativo / integrado). Mismo lote analitico C1-C4 (tasa por distrito, violencia por turno,
cobertura vs denuncias, delito por zona) en: SQLite-vistas (A), SQLite-detalle pre-unido (B) y motor
particionado (1,1) y (2,4). Mide latencia/throughput y verifica equivalencia de resultados.
Uso: ENTREGA=<ruta> python3 exp03_comparativo.py"""
import csv, os, time
import numpy as np, pandas as pd
from exp_lib import *
import exp02_bigdata as e2

ESC = [1, 100, 1000]
REPS = {1: 20, 100: 10, 1000: 5}
SQL = {
 "C1": """SELECT nombre_distrito, SUM(num_denuncias) AS n,
          ROUND(SUM(num_denuncias)*100000.0/poblacion_aprox,1) AS tasa,
          ROUND(100.0*SUM(CASE WHEN es_violento=1 THEN num_denuncias ELSE 0 END)/SUM(num_denuncias),1) AS pv
          FROM vw_denuncias_detalle GROUP BY nombre_distrito, poblacion_aprox""",
 "C2": """SELECT turno, SUM(num_denuncias) AS n,
          ROUND(100.0*SUM(CASE WHEN es_violento=1 THEN num_denuncias ELSE 0 END)/SUM(num_denuncias),1) AS pv
          FROM vw_denuncias_detalle GROUP BY turno""",
 "C3": """SELECT nivel_cobertura, COUNT(*) AS dias, SUM(denuncias) AS n, ROUND(AVG(denuncias),1) AS dd,
          ROUND(1.0*SUM(denuncias)/NULLIF(SUM(patrullas_operativas),0),2) AS dxp FROM vw_distrito_dia GROUP BY nivel_cobertura""",
 "C4": """SELECT zona, delito, SUM(num_denuncias) AS n FROM vw_denuncias_detalle GROUP BY zona, delito""",
}


def sql_batch(con, cfg):
    out = {}
    for k, s in SQL.items():
        out[k] = con.execute(s if cfg == "A" else to_B(s)).fetchall()
    return out


def equivalentes(sq, pr):
    """Compara resultados de SQLite (sq) y del motor particionado (pr)."""
    ok = True
    c1 = {r[0]: r[1:] for r in sq["C1"]}
    for nom, row in pr["C1"].iterrows():
        ok &= c1[nom][0] == row.n and abs(c1[nom][1] - row.tasa100k) < 0.0051 and abs(c1[nom][2] - row.pct_viol) < 0.051
    c2 = {r[0]: r[1:] for r in sq["C2"]}
    for nom, row in pr["C2"].iterrows():
        ok &= c2[nom][0] == row.n and abs(c2[nom][1] - row.pct_viol) < 0.051
    c3 = {r[0]: r[1:] for r in sq["C3"]}
    for nom, row in pr["C3"].iterrows():
        a = c3[nom]
        ok &= a[0] == row.dias and a[1] == row.n and abs(a[2] - row.den_dia) < 0.051
        ok &= (a[3] is None and np.isnan(row.den_x_patrulla)) or (a[3] is not None and abs(a[3] - row.den_x_patrulla) < 0.0051)
    c4 = {(r[0], r[1]): r[2] for r in sq["C4"]}
    for _, row in pr["C4"].iterrows():
        ok &= c4[(row.zona, row.de)] == row.n
    return bool(ok)


def main():
    det0, meta = e2.load_base()
    out = open(os.path.join(OUT, "exp03_raw.csv"), "w", newline="", encoding="utf-8")
    w = csv.writer(out); w.writerow(["k", "filas", "motor", "rep", "ms", "filas_por_s", "cpu_s", "equivalente_a_SQL"])
    for k in ESC:
        con, path = build_db(k); add_materialized(con)
        nf = con.execute("select count(*) from Fact_Denuncia_Delito").fetchone()[0]
        det = e2.scale(det0, k)
        ref = sql_batch(con, "A")
        eq = {}
        for motor, fn in [("SQLite-A (vistas, 5 joins)", lambda: sql_batch(con, "A")),
                          ("SQLite-B (detalle pre-unido)", lambda: sql_batch(con, "B")),
                          ("Particionado W1-P1", lambda: e2.run_batch(det, 1, 1, meta)),
                          ("Particionado W2-P4", lambda: e2.run_batch(det, 4, 2, meta))]:
            fn()
            for r in range(1, REPS[k] + 1):
                c0 = cpu_s(); t0 = time.perf_counter(); res = fn(); s = time.perf_counter() - t0
                if motor.startswith("Part"):
                    eq[motor] = equivalentes(ref, res); flag = eq[motor]
                else:
                    flag = all(sorted(map(str, ref[q])) == sorted(map(str, res[q])) for q in SQL)
                w.writerow([k, nf, motor, r, round(s * 1000, 2), round(nf / s), round(cpu_s() - c0, 4), flag])
            out.flush(); print(f"k={k} {motor} ok", flush=True)
        con.close(); os.remove(path); del det
    out.close()


if __name__ == "__main__":
    main()
