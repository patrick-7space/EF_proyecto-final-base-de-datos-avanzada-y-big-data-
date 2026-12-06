# -*- coding: utf-8 -*-
"""Pipeline automatizado de base de datos (evidencia de automatizacion, informe 3.4.3 y RUN-06).
Un solo comando: fuentes CSV -> ETL (staging, validacion, carga) -> vistas/KPI -> escenarios OLAP -> verificaciones.
Termina con codigo 0 si todas las verificaciones pasan y 1 si alguna falla (apto para programarse en cron/Task Scheduler).
Uso: ENTREGA=<carpeta entrega> python3 automatizacion_pipeline.py"""
import contextlib, importlib.util, io, os, shutil, sqlite3, sys, time, hashlib
from exp_lib import ENTREGA, SQL_DIR, OUT, FUENTES, queries_olap, read

LOG = []
def log(m):
    l = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {m}"; print(l, flush=True); LOG.append(l)

def sha(p): return hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]

def main():
    t0 = time.perf_counter(); fallas = []
    work = "/tmp/pipeline_work"; shutil.rmtree(work, ignore_errors=True); os.makedirs(work)
    log("== PASO 0: entradas ==")
    for f in ("F1_denuncias.csv", "F2_patrullaje.csv"):
        log(f"  {f} sha256[:16]={sha(os.path.join(FUENTES, f))}")
    log("== PASO 1: ETL (extraccion, staging, validacion RC-01..05, transformacion T-01..04, carga, bitacora) ==")
    spec = importlib.util.spec_from_file_location("etl", os.path.join(ENTREGA, "ETL", "etl_seguridad_ciudadana.py"))
    etl = importlib.util.module_from_spec(spec)
    with contextlib.redirect_stdout(io.StringIO()):
        spec.loader.exec_module(etl)
    etl.CSV_F1 = os.path.join(FUENTES, "F1_denuncias.csv"); etl.CSV_F2 = os.path.join(FUENTES, "F2_patrullaje.csv")
    etl.CARPETA_EVID = work; etl.DB_PATH = os.path.join(work, "dm.db")
    t1 = time.perf_counter()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        etl.main()
    log(f"  ETL terminado en {time.perf_counter() - t1:.3f} s")
    con = sqlite3.connect(etl.DB_PATH)
    leidas, rech, hecho, estado = con.execute("select filas_leidas,filas_rechazadas,filas_cargadas,estado from stg_bitacora").fetchone()
    den = con.execute("select sum(num_denuncias) from Fact_Denuncia_Delito").fetchone()[0]
    log(f"  bitacora: leidas={leidas} rechazadas={rech} hechos={hecho} estado={estado} sum(num_denuncias)={den}")
    def chk(nombre, ok):
        log(f"  [{'OK ' if ok else 'FALLA'}] {nombre}")
        if not ok: fallas.append(nombre)
    chk("filas leidas = 3381", leidas == 3381); chk("filas rechazadas = 60", rech == 60)
    chk("filas de hecho = 1751", hecho == 1751); chk("cuadre SUM(num_denuncias) = 3196", den == 3196)
    chk("PRAGMA integrity_check = ok", con.execute("pragma integrity_check").fetchone()[0] == "ok")
    chk("PRAGMA foreign_key_check sin violaciones", con.execute("pragma foreign_key_check").fetchall() == [])
    log("== PASO 2: vistas de consumo y KPI (04_vistas_kpi.sql) ==")
    con.executescript(read(os.path.join(SQL_DIR, "04_vistas_kpi.sql"))); con.commit()
    kpi = dict(con.execute("select kpi, valor from vw_kpi_global").fetchall())
    for k, v in kpi.items(): log(f"  {k} = {v}")
    esperado = {"K1 Denuncias totales": 3196.0, "K3 % delitos violentos": 49.3, "K4 % denuncias en turno Noche": 38.2,
                "K6 Denuncias por patrulla-día": 2.94, "K7 % distrito-día sin dato de patrullaje": 10.7, "K8 Víctimas por denuncia": 1.21}
    for k, v in esperado.items(): chk(f"{k} = {v}", abs(kpi[k] - v) < 1e-9)
    log("== PASO 3: escenarios OLAP E1..E6 ==")
    esp_filas = {"E1": 10, "E2": 8, "E3": 5, "E4": 4, "E5": 40, "E6": 10}
    for qid, sql in queries_olap().items():
        if qid in esp_filas:
            t = time.perf_counter(); n = len(con.execute(sql).fetchall())
            chk(f"{qid}: {n} filas (esperado {esp_filas[qid]}) en {1000 * (time.perf_counter() - t):.1f} ms", n == esp_filas[qid])
    log("== PASO 4: trazabilidad (equivalente SQLite de consulta_trazabilidad.sql) ==")
    n_tr = con.execute("""SELECT COUNT(*) FROM Fact_Denuncia_Delito f JOIN stg_bitacora b ON b.id_carga = f.id_carga
                          JOIN Dim_Distrito d ON d.id_distrito = f.id_distrito JOIN Dim_Tiempo t ON t.id_tiempo = f.id_tiempo""").fetchone()[0]
    chk(f"toda fila de hecho llega a su carga y dimensiones ({n_tr} de 1751)", n_tr == 1751)
    n_rc, s_rc = con.execute("SELECT COUNT(*), SUM(n) FROM (SELECT COUNT(*) n FROM stg_rechazos GROUP BY regla_violada, tabla_origen)").fetchone()
    chk(f"rechazos auditables: {n_rc} grupos regla/origen, {s_rc} filas", s_rc == 60)
    con.close()
    log(f"== RESULTADO: {'EXITOSO' if not fallas else 'CON FALLAS: ' + ', '.join(fallas)} | total {time.perf_counter() - t0:.2f} s ==")
    open(os.path.join(OUT, "pipeline_automatizado.log"), "w", encoding="utf-8").write("\n".join(LOG) + "\n")
    return 1 if fallas else 0

if __name__ == "__main__":
    sys.exit(main())
