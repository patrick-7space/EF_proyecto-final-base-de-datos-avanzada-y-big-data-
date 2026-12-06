# -*- coding: utf-8 -*-
"""Consolida resultados/*.csv en tablas resumen (CSV) y genera las figuras del informe."""
import os, json
import pandas as pd, numpy as np
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from exp_lib import OUT

FIG = os.path.join(OUT, "figuras"); os.makedirs(FIG, exist_ok=True)
C = dict(azul="#2F5D8C", naranja="#D9822B", verde="#3A8F6B", gris="#7A7F87", morado="#7A5BA6", rojo="#B5443B")
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": .25, "axes.titlesize": 10, "axes.titleweight": "bold"})
fmt = lambda v: f"{v:,.0f}".replace(",", " ")

sql = pd.read_csv(f"{OUT}/exp01_sql_raw.csv"); etl = pd.read_csv(f"{OUT}/exp01_etl_raw.csv")
bd = pd.read_csv(f"{OUT}/exp02_raw.csv"); cmp_ = pd.read_csv(f"{OUT}/exp03_raw.csv")

# ---- tablas resumen
def agg(df, by, col="ms"):
    g = df.groupby(by)[col].agg(n="size", media="mean", sd="std", mediana="median", min="min", max="max",
                                 p95=lambda s: s.quantile(.95)).reset_index()
    g["cv_pct"] = 100 * g.sd / g.media
    return g
t_sql = agg(sql, ["config", "k", "filas_hecho", "consulta"]); t_sql.to_csv(f"{OUT}/tabla_exp01_sql.csv", index=False)
t_etl = etl.groupby("k").agg(n=("s", "size"), filas_leidas=("filas_leidas", "first"), rech=("filas_rechazadas", "first"),
        pct_rech=("pct_rechazo", "first"), hecho=("filas_hecho", "first"), s_media=("s", "mean"), s_sd=("s", "std"),
        thr=("filas_por_s", "mean"), cpu=("cpu_s", "mean"), rss=("rss_mb", "max")).reset_index()
t_etl.to_csv(f"{OUT}/tabla_exp01_etl.csv", index=False)
t_bd = bd.groupby(["k", "filas", "workers", "particiones"]).agg(n=("ms", "size"), ms=("ms", "mean"), sd=("ms", "std"),
        p95=("ms", lambda s: s.quantile(.95)), thr=("filas_por_s", "mean"), cpu=("cpu_s", "mean"), rss=("rss_mb", "max"),
        valida=("valida", "all")).reset_index()
base = t_bd[(t_bd.workers == 1) & (t_bd.particiones == 1)].set_index("k").ms
t_bd["speedup"] = t_bd.apply(lambda r: base[r.k] / r.ms, axis=1)
t_bd["util_cpu"] = t_bd.cpu / (t_bd.ms / 1000)
t_bd.to_csv(f"{OUT}/tabla_exp02.csv", index=False)
t_cmp = cmp_.groupby(["k", "filas", "motor"]).agg(n=("ms", "size"), ms=("ms", "mean"), sd=("ms", "std"),
        p95=("ms", lambda s: s.quantile(.95)), thr=("filas_por_s", "mean"), cpu=("cpu_s", "mean"),
        equiv=("equivalente_a_SQL", "all")).reset_index()
t_cmp.to_csv(f"{OUT}/tabla_exp03.csv", index=False)

# ---- Fig A: SQL
fig, ax = plt.subplots(1, 2, figsize=(8.6, 3.5))
for q, col, lab in [("E1", C["azul"], "E1 roll-up"), ("E4", C["naranja"], "E4 cobertura (distrito-día)"), ("KPI", C["verde"], "KPI global (7 indicadores)")]:
    for cfg, ls, mk in [("A", "-", "o"), ("B", "--", "s")]:
        d = t_sql[(t_sql.consulta == q) & (t_sql.config == cfg)]
        ax[0].errorbar(d.filas_hecho, d.media, yerr=d.sd, color=col, ls=ls, marker=mk, ms=4, lw=1.4, capsize=2,
                       label=f"{lab} · {'vistas' if cfg == 'A' else 'pre-unido'}")
ax[0].set_xscale("log"); ax[0].set_yscale("log"); ax[0].set_xlabel("Filas en la tabla de hechos"); ax[0].set_ylabel("Latencia media (ms), barras = ±1 DE")
ax[0].set_title("Latencia de consultas vs. volumen"); ax[0].legend(fontsize=6.3, loc="upper left", frameon=False)
rat = t_sql.pivot_table(index=["k", "consulta"], columns="config", values="media").reset_index(); rat["mejora"] = rat.A / rat.B
piv = rat[rat.k == 1000].set_index("consulta").mejora
ax[1].bar(piv.index, piv.values, color=C["verde"]); ax[1].axhline(1, color=C["gris"], lw=1)
for i, (q, v) in enumerate(piv.items()): ax[1].text(i, v + .02, f"{v:.2f}×", ha="center", fontsize=8)
ax[1].set_ylabel("Latencia A / latencia B"); ax[1].set_title("Ganancia del detalle pre-unido (1,75 M filas)"); ax[1].set_ylim(0, piv.max() * 1.25)
fig.tight_layout(); fig.savefig(f"{FIG}/fig_exp01_sql.png", dpi=200); plt.close(fig)

# ---- Fig B: ETL
fig, ax = plt.subplots(1, 2, figsize=(8.6, 3.2))
ax[0].errorbar(t_etl.filas_leidas, t_etl.s_media, yerr=t_etl.s_sd.fillna(0), marker="o", color=C["azul"], capsize=3)
ax[0].set_xscale("log"); ax[0].set_yscale("log"); ax[0].set_xlabel("Filas leídas (F1 + F2)"); ax[0].set_ylabel("Tiempo del ETL (s)"); ax[0].set_title("Tiempo total del ETL")
for _, r in t_etl.iterrows(): ax[0].annotate(f"{r.s_media:.2f} s", (r.filas_leidas, r.s_media), textcoords="offset points", xytext=(4, -11), fontsize=8)
ax[1].bar([fmt(x) for x in t_etl.filas_leidas], t_etl.thr, color=C["naranja"])
for i, v in enumerate(t_etl.thr): ax[1].text(i, v + 600, fmt(v), ha="center", fontsize=8)
ax[1].set_xlabel("Filas leídas"); ax[1].set_ylabel("Filas por segundo"); ax[1].set_title("Throughput del ETL"); ax[1].set_ylim(0, t_etl.thr.max() * 1.15)
fig.tight_layout(); fig.savefig(f"{FIG}/fig_exp01_etl.png", dpi=200); plt.close(fig)

# ---- Fig C: Big Data particionado
fig, ax = plt.subplots(1, 2, figsize=(8.6, 3.5))
cols = {(1, 1): C["azul"], (1, 4): C["gris"], (2, 2): C["verde"], (2, 4): C["naranja"], (2, 8): C["rojo"]}
for (W, P), col in cols.items():
    d = t_bd[(t_bd.workers == W) & (t_bd.particiones == P)]
    ax[0].errorbar(d.filas, d.ms, yerr=d.sd, color=col, marker="o", ms=4, capsize=2, label=f"{W} proc. · {P} part.")
ax[0].set_xscale("log"); ax[0].set_yscale("log"); ax[0].set_xlabel("Filas de hecho"); ax[0].set_ylabel("Latencia del lote Q1–Q4 (ms)")
ax[0].set_title("Latencia por configuración"); ax[0].legend(fontsize=7, frameon=False)
d = t_bd[t_bd.k == 5000].copy(); d["et"] = d.workers.astype(str) + " proc.\n" + d.particiones.astype(str) + " part."
ax[1].bar(d.et, d.speedup, color=[cols[(r.workers, r.particiones)] for r in d.itertuples()]); ax[1].axhline(1, color=C["gris"], lw=1)
for i, v in enumerate(d.speedup): ax[1].text(i, v + .02, f"{v:.2f}×", ha="center", fontsize=8)
ax[1].set_ylabel("Aceleración vs. 1 proceso / 1 partición"); ax[1].set_title("Aceleración a 8,75 M filas"); ax[1].set_ylim(0, 1.3)
fig.tight_layout(); fig.savefig(f"{FIG}/fig_exp02_bigdata.png", dpi=200); plt.close(fig)

# ---- Fig D: comparativo
fig, ax = plt.subplots(figsize=(6.4, 3.5))
mc = {"SQLite-A (vistas, 5 joins)": C["azul"], "SQLite-B (detalle pre-unido)": C["verde"], "Particionado W1-P1": C["naranja"], "Particionado W2-P4": C["rojo"]}
for m, col in mc.items():
    d = t_cmp[t_cmp.motor == m]
    ax.errorbar(d.filas, d.ms, yerr=d.sd, marker="o", ms=4, capsize=2, color=col, label=m)
ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlabel("Filas de hecho"); ax.set_ylabel("Latencia del lote C1–C4 (ms)")
ax.set_title("Mismo lote analítico en cuatro motores"); ax.legend(fontsize=7, frameon=False)
fig.tight_layout(); fig.savefig(f"{FIG}/fig_exp03_comparativo.png", dpi=200); plt.close(fig)
print("ok")
