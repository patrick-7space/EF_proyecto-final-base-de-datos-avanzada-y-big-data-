# -*- coding: utf-8 -*-
"""EXP-01 (BI). (a) Latencia de las consultas OLAP/KPI sobre el Data Mart por escala y configuracion
(A = vistas con 5 joins, B = detalle pre-unido); (b) ETL: tiempo y throughput por escala.
Uso: ENTREGA=<ruta> python3 exp01_bi.py [sql|etl|all]"""
import csv, os, sys, time, io, contextlib, importlib.util, datetime, shutil
from exp_lib import *

ESCALAS = [1, 10, 100, 1000]
REPS = {1: 30, 10: 30, 100: 12, 1000: 5}
WARM = {1: 3, 10: 3, 100: 2, 1000: 1}


def run_sql():
    q = queries_olap()
    out = open(os.path.join(OUT, "exp01_sql_raw.csv"), "w", newline="", encoding="utf-8")
    w = csv.writer(out); w.writerow(["config", "k", "filas_hecho", "consulta", "rep", "ms", "filas_salida", "cpu_s"])
    build = open(os.path.join(OUT, "exp01_build.csv"), "w", newline="", encoding="utf-8")
    wb = csv.writer(build); wb.writerow(["k", "filas_hecho", "t_carga_escala_s", "t_materializar_s", "tam_db_mb"])
    for k in ESCALAS:
        t0 = time.perf_counter(); con, path = build_db(k); tb = time.perf_counter() - t0
        nf = con.execute("select count(*) from Fact_Denuncia_Delito").fetchone()[0]
        tm = add_materialized(con)
        wb.writerow([k, nf, round(tb, 2), round(tm, 2), round(os.path.getsize(path) / 1e6, 1)]); build.flush()
        print(f"k={k} filas={nf} build={tb:.1f}s mat={tm:.1f}s", flush=True)
        for cfg in ["A", "B"]:
            for qid, sql in q.items():
                s = sql if cfg == "A" else to_B(sql)
                for _ in range(WARM[k]):
                    con.execute(s).fetchall()
                for r in range(1, REPS[k] + 1):
                    c0 = cpu_s(); t0 = time.perf_counter()
                    rows = con.execute(s).fetchall()
                    ms = (time.perf_counter() - t0) * 1000
                    w.writerow([cfg, k, nf, qid, r, round(ms, 3), len(rows), round(cpu_s() - c0, 4)])
                out.flush()
                print(f"  {cfg} k={k} {qid} ok", flush=True)
        con.close(); os.remove(path)
    out.close(); build.close()


def escalar_fuentes(k, d):
    """Replica k veces F1/F2 desplazando fechas -14*j dias e id_denuncia con sufijo (mantiene RC-03 y la tasa de errores)."""
    f1 = list(csv.reader(open(os.path.join(FUENTES, "F1_denuncias.csv"), encoding="utf-8")))
    f2 = list(csv.reader(open(os.path.join(FUENTES, "F2_patrullaje.csv"), encoding="utf-8")))
    def shift(s, j):
        try:
            return (datetime.date.fromisoformat(s.strip()) - datetime.timedelta(days=14 * j)).isoformat()
        except Exception:
            return s
    with open(os.path.join(d, "F1_denuncias.csv"), "w", newline="", encoding="utf-8") as fh:
        wr = csv.writer(fh); wr.writerow(f1[0])
        for j in range(k):
            for r in f1[1:]:
                r2 = list(r); r2[0] = (r[0] + f"-{j}") if r[0].strip() else r[0]; r2[2] = shift(r[2], j); wr.writerow(r2)
    with open(os.path.join(d, "F2_patrullaje.csv"), "w", newline="", encoding="utf-8") as fh:
        wr = csv.writer(fh); wr.writerow(f2[0])
        for j in range(k):
            for r in f2[1:]:
                r2 = list(r); r2[1] = shift(r[1], j); wr.writerow(r2)
    return len(f1) - 1 + len(f2) - 1  # no multiplicado: filas base


def run_etl():
    spec = importlib.util.spec_from_file_location("etl", os.path.join(ENTREGA, "ETL", "etl_seguridad_ciudadana.py"))
    etl = importlib.util.module_from_spec(spec)
    with contextlib.redirect_stdout(io.StringIO()):
        spec.loader.exec_module(etl)
    out = open(os.path.join(OUT, "exp01_etl_raw.csv"), "w", newline="", encoding="utf-8")
    w = csv.writer(out); w.writerow(["k", "rep", "filas_leidas", "filas_rechazadas", "pct_rechazo", "filas_hecho",
                                     "denuncias_cargadas", "s", "filas_por_s", "cpu_s", "rss_mb"])
    import psutil
    for k, reps in [(1, 10), (10, 5), (100, 3)]:
        d = os.path.join(WORK, f"src_k{k}"); os.makedirs(d, exist_ok=True)
        base = escalar_fuentes(k, d)
        etl.CSV_F1 = os.path.join(d, "F1_denuncias.csv"); etl.CSV_F2 = os.path.join(d, "F2_patrullaje.csv")
        etl.CARPETA_EVID = d; etl.DB_PATH = os.path.join(d, "dm.db")
        for r in range(1, reps + 1):
            etl.log_lineas.clear(); etl.rechazos_mem.clear()
            c0 = cpu_s(); t0 = time.perf_counter()
            with contextlib.redirect_stdout(io.StringIO()):
                etl.main()
            s = time.perf_counter() - t0
            import sqlite3 as sq
            con = sq.connect(etl.DB_PATH)
            leidas, rech, cargadas = con.execute("select filas_leidas,filas_rechazadas,filas_cargadas from stg_bitacora").fetchone()
            den = con.execute("select sum(num_denuncias) from Fact_Denuncia_Delito").fetchone()[0]
            con.close()
            w.writerow([k, r, leidas, rech, round(100 * rech / leidas, 3), cargadas, den, round(s, 3),
                        round(leidas / s, 0), round(cpu_s() - c0, 3), round(psutil.Process().memory_info().rss / 1e6, 0)])
            out.flush(); print(f"ETL k={k} rep={r} {s:.2f}s leidas={leidas} rech={rech} hecho={cargadas} den={den}", flush=True)
        shutil.rmtree(d, ignore_errors=True)
    out.close()


if __name__ == "__main__":
    m = sys.argv[1] if len(sys.argv) > 1 else "all"
    if m in ("sql", "all"): run_sql()
    if m in ("etl", "all"): run_etl()
