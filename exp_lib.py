# -*- coding: utf-8 -*-
"""Utilidades comunes de los experimentos RE6 (Grupo 5, Caso 4 - Seguridad ciudadana).
Variable de entorno ENTREGA = carpeta 'entrega' del proyecto (con SQL/, ETL/, Spark/, Fuentes/).
"""
import os, re, sqlite3, time, resource, statistics, platform, sys

SEED = 54
ENTREGA = os.environ.get("ENTREGA", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
SQL_DIR = os.path.join(ENTREGA, "SQL")
DB_BASE = os.path.join(ENTREGA, "ETL", "salida", "dm_seguridad_ciudadana.db")
SPARK_DATA = os.path.join(ENTREGA, "Spark", "data")
FUENTES = os.path.join(ENTREGA, "Fuentes")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resultados")
WORK = os.environ.get("WORK", "/tmp/exp_work")
os.makedirs(OUT, exist_ok=True); os.makedirs(WORK, exist_ok=True)


def cpu_s():
    a = resource.getrusage(resource.RUSAGE_SELF); b = resource.getrusage(resource.RUSAGE_CHILDREN)
    return a.ru_utime + a.ru_stime + b.ru_utime + b.ru_stime


def stats(xs):
    xs = sorted(xs); n = len(xs)
    m = statistics.mean(xs); s = statistics.stdev(xs) if n > 1 else 0.0
    p95 = xs[min(n - 1, int(round(0.95 * (n - 1))))]
    return dict(n=n, media=m, mediana=statistics.median(xs), sd=s, cv=(s / m * 100 if m else 0),
                min=xs[0], max=xs[-1], p95=p95)


def read(path):
    with open(path, encoding="utf-8-sig") as fh:
        return fh.read()


def queries_olap():
    """Devuelve {id: sql} con E1..E6 de 05_escenarios_olap.sql + KPI global."""
    txt = read(os.path.join(SQL_DIR, "05_escenarios_olap.sql"))
    parts = re.split(r"(?m)^-- (E\d) ", txt)
    q = {}
    for i in range(1, len(parts), 2):
        body = parts[i + 1].split("\n", 1)[1]   # la 1.a linea es el resto del comentario de cabecera
        sql = "\n".join(l for l in body.splitlines() if not l.strip().startswith("--")).strip()
        q[parts[i]] = sql.rstrip(";")
    q["KPI"] = "SELECT kpi, valor FROM vw_kpi_global"
    return q


def build_db(k, path=None):
    """Data mart escalado k veces (k replicas de los 14 dias, id_tiempo + j*10000). k=1 = original."""
    path = path or os.path.join(WORK, f"dm_k{k}.db")
    if os.path.exists(path):
        os.remove(path)
    con = sqlite3.connect(path)
    base = sqlite3.connect(DB_BASE)
    ddl = [r[0] for r in base.execute(
        "select sql from sqlite_master where type='table' and name in "
        "('Dim_Tiempo','Dim_Distrito','Dim_Delito','Dim_Turno','Dim_Cobertura_Policial','Fact_Denuncia_Delito')")]
    base.close()
    for d in ddl:
        con.execute(d)
    con.execute("ATTACH DATABASE ? AS b", (DB_BASE,))
    for t in ["Dim_Distrito", "Dim_Delito", "Dim_Turno", "Dim_Cobertura_Policial"]:
        con.execute(f"INSERT INTO {t} SELECT * FROM b.{t}")
    con.execute("CREATE TEMP TABLE n(j INTEGER)")
    con.executemany("INSERT INTO n VALUES(?)", [(j,) for j in range(k)])
    con.execute("""INSERT INTO Dim_Tiempo SELECT t.id_tiempo + n.j*10000, t.fecha, t.dia, t.mes, t.nombre_mes,
                   t.anio, t.trimestre, t.dia_semana, t.nombre_dia, t.es_fin_semana FROM b.Dim_Tiempo t, n""")
    con.execute("""INSERT INTO Fact_Denuncia_Delito SELECT f.id_tiempo + n.j*10000, f.id_distrito, f.id_turno,
                   f.id_delito, f.id_cobertura, f.num_denuncias, f.num_victimas, f.efectivos_servicio,
                   f.patrullas_operativas, f.horas_patrullaje, f.id_carga FROM b.Fact_Denuncia_Delito f, n""")
    con.commit(); con.execute("DETACH DATABASE b")
    con.executescript(read(os.path.join(SQL_DIR, "04_vistas_kpi.sql")))
    con.commit()
    return con, path


def add_materialized(con):
    """Configuracion B: detalle pre-unido (tabla) + vistas de KPI sobre esa tabla (prefijo bv_)."""
    t0 = time.perf_counter()
    con.execute("DROP TABLE IF EXISTS mv_detalle")
    con.execute("CREATE TABLE mv_detalle AS SELECT * FROM vw_denuncias_detalle")
    con.commit()
    build_s = time.perf_counter() - t0
    sql = read(os.path.join(SQL_DIR, "04_vistas_kpi.sql"))
    sql = sql[sql.index("DROP VIEW IF EXISTS vw_distrito_dia"):]
    sql = (sql.replace("vw_denuncias_detalle", "mv_detalle").replace("vw_distrito_dia", "bv_distrito_dia")
              .replace("vw_kpi_distrito", "bv_kpi_distrito").replace("vw_kpi_global", "bv_kpi_global"))
    con.executescript(sql); con.commit()
    return build_s


def to_B(sql):
    return (sql.replace("vw_denuncias_detalle", "mv_detalle").replace("vw_distrito_dia", "bv_distrito_dia")
               .replace("vw_kpi_distrito", "bv_kpi_distrito").replace("vw_kpi_global", "bv_kpi_global"))


def entorno():
    import pandas, numpy
    return {"python": sys.version.split()[0], "sqlite": sqlite3.sqlite_version, "pandas": pandas.__version__,
            "numpy": numpy.__version__, "so": platform.platform(), "cpus": os.cpu_count(),
            "cpu": [l.split(":")[1].strip() for l in open("/proc/cpuinfo") if l.startswith("model name")][0],
            "ram_mb": int(open("/proc/meminfo").readline().split()[1]) // 1024}
