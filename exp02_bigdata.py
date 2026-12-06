# -*- coding: utf-8 -*-
"""EXP-02 (Big Data, procesamiento particionado).
Motor equivalente a las consultas Q1-Q4 de Spark: repartición por clave (id_tiempo,id_distrito) ->
procesamiento paralelo por partición (map, multiprocessing) -> reducción de parciales (reduce).
NOTA: PySpark no estaba instalado en el entorno de medición; ver exp_spark_escalabilidad.py para
repetir el mismo experimento con Spark en la máquina del equipo.
Uso: ENTREGA=<ruta> python3 exp02_bigdata.py"""
import csv, os, sys, time, multiprocessing as mp
import numpy as np, pandas as pd
from exp_lib import *

ESCALAS = [1, 100, 1000, 5000]
REPS = {1: 20, 100: 10, 1000: 7, 5000: 5}
CONFIGS = [(1, 1), (1, 4), (2, 2), (2, 4), (2, 8)]   # (workers, particiones)
_G = {}


def load_base():
    rd = lambda n: pd.read_csv(os.path.join(SPARK_DATA, n + ".csv"))
    f = rd("fact_denuncia_delito"); dd = rd("dim_distrito"); de = rd("dim_delito"); dc = rd("dim_cobertura_policial")
    zonas = {z: i for i, z in enumerate(sorted(dd.zona.unique()))}
    det = pd.DataFrame({
        "t": f.id_tiempo.astype("int32"), "d": f.id_distrito.astype("int8"), "tu": f.id_turno.astype("int8"),
        "de": f.id_delito.astype("int8"), "cob": f.id_cobertura.astype("int8"),
        "n": f.num_denuncias.astype("int32"), "v": f.num_victimas.astype("int32"),
        "pat": f.patrullas_operativas.fillna(0).astype("int16")})
    det["viol"] = det.de.map(de.set_index("id_delito").es_violento).astype("int8")
    det["zona"] = det.d.map(dd.set_index("id_distrito").zona.map(zonas)).astype("int8")
    meta = dict(pob=dd.set_index("id_distrito").poblacion_aprox.to_dict(),
                nom=dd.set_index("id_distrito").nombre_distrito.to_dict(),
                turno=rd("dim_turno").set_index("id_turno").nombre_turno.to_dict(),
                cob=dc.set_index("id_cobertura").nivel_cobertura.to_dict(),
                zona={v: k for k, v in zonas.items()}, delito=de.set_index("id_delito").tipo_especifico.to_dict())
    return det, meta


def scale(det, k):
    if k == 1:
        return det.copy()
    big = pd.concat([det] * k, ignore_index=True)
    big["t"] = (big.t.to_numpy() + np.repeat(np.arange(k, dtype="int32") * 10000, len(det))).astype("int32")
    return big


def _map(args):
    lo, hi = args
    p = _G["S"].iloc[lo:hi]
    p = p.assign(nviol=p.n * p.viol)
    r = {"C1": p.groupby("d")[["n", "nviol"]].sum(), "C2": p.groupby("tu")[["n", "nviol"]].sum()}
    dd = p.groupby(["t", "d", "cob"]).agg(n=("n", "sum"), pat=("pat", "max")).reset_index()
    r["C3"] = dd.groupby("cob").agg(dias=("n", "size"), n=("n", "sum"), pat=("pat", "sum"))
    r["C4"] = p.groupby(["zona", "de"])["n"].sum()
    return r


def run_batch(det, P, W, meta):
    """Una ejecución completa (shuffle + map + reduce) de Q1-Q4. Devuelve dict de resultados."""
    # --- shuffle: particionar por clave (t,d) -> mismas distrito-día en la misma partición
    if P == 1:
        S = det; bounds = [(0, len(det))]
    else:
        part = ((det.t.to_numpy().astype("int64") * 31 + det.d.to_numpy()) % P).astype("int8")
        order = np.argsort(part, kind="stable")
        S = det.iloc[order]
        cnt = np.bincount(part, minlength=P); ends = np.cumsum(cnt); starts = ends - cnt
        bounds = list(zip(starts.tolist(), ends.tolist()))
    _G["S"] = S
    # --- map
    if W == 1:
        parts = [_map(b) for b in bounds]
    else:
        ctx = mp.get_context("fork")
        with ctx.Pool(W) as pool:
            parts = pool.map(_map, bounds, chunksize=1)
    # --- reduce
    out = {}
    out["C1"] = pd.concat([x["C1"] for x in parts]).groupby(level=0).sum()
    out["C2"] = pd.concat([x["C2"] for x in parts]).groupby(level=0).sum()
    out["C3"] = pd.concat([x["C3"] for x in parts]).groupby(level=0).sum()
    out["C4"] = pd.concat([x["C4"] for x in parts]).groupby(level=[0, 1]).sum()
    return finalizar(out, meta)


def hup(x, d):
    """Redondeo half-up (igual que ROUND de SQL), no half-even de numpy."""
    x = np.asarray(x, dtype="float64")
    return np.floor(x * 10 ** d + 0.5 + 1e-9) / 10 ** d


def finalizar(o, meta):
    c1 = o["C1"].copy(); c1["tasa100k"] = hup(c1.n * 1e5 / c1.index.map(meta["pob"]), 1)
    c1["pct_viol"] = hup(100.0 * c1.nviol / c1.n, 1); c1.index = c1.index.map(meta["nom"])
    c2 = o["C2"].copy(); c2["pct_viol"] = hup(100.0 * c2.nviol / c2.n, 1); c2.index = c2.index.map(meta["turno"])
    c3 = o["C3"].copy(); c3["den_dia"] = hup(c3.n / c3.dias, 1)
    c3["den_x_patrulla"] = hup(np.where(c3.pat > 0, c3.n / c3.pat.where(c3.pat > 0), np.nan), 2); c3.index = c3.index.map(meta["cob"])
    c4 = o["C4"].reset_index(); c4["zona"] = c4.zona.map(meta["zona"]); c4["de"] = c4.de.map(meta["delito"])
    c4 = c4.sort_values(["zona", "n", "de"], ascending=[True, False, True])
    return {"C1": c1, "C2": c2, "C3": c3, "C4": c4}


def validar(res, base, k):
    """Compara contra la ejecución k=1: aditivos x k, razones iguales."""
    ok = True
    ok &= (res["C1"].n == base["C1"].n * k).all() and np.allclose(res["C1"].pct_viol, base["C1"].pct_viol, atol=0.11)
    ok &= (res["C2"].n == base["C2"].n * k).all()
    ok &= (res["C3"].dias == base["C3"].dias * k).all() and (res["C3"].n == base["C3"].n * k).all()
    ok &= (res["C4"].n.to_numpy() == base["C4"].n.to_numpy() * k).all()
    return bool(ok)


def main():
    det0, meta = load_base()
    base = run_batch(det0, 1, 1, meta)
    assert int(base["C1"].n.sum()) == 3196, "cuadre con el ETL (3196 denuncias)"
    out = open(os.path.join(OUT, "exp02_raw.csv"), "w", newline="", encoding="utf-8")
    w = csv.writer(out); w.writerow(["k", "filas", "workers", "particiones", "rep", "ms", "filas_por_s", "cpu_s", "rss_mb", "valida"])
    import psutil
    for k in ESCALAS:
        det = scale(det0, k)
        for (W, P) in CONFIGS:
            run_batch(det, P, W, meta)     # calentamiento
            for r in range(1, REPS[k] + 1):
                c0 = cpu_s(); t0 = time.perf_counter()
                res = run_batch(det, P, W, meta)
                s = time.perf_counter() - t0
                ok = validar(res, base, k)
                w.writerow([k, len(det), W, P, r, round(s * 1000, 2), round(len(det) / s), round(cpu_s() - c0, 4),
                            round(psutil.Process().memory_info().rss / 1e6), ok])
            out.flush(); print(f"k={k} W={W} P={P} ok", flush=True)
        del det
    out.close()


if __name__ == "__main__":
    main()
