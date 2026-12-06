# -*- coding: utf-8 -*-
"""EXP-02 con Apache Spark (para ejecutar en la maquina del equipo; requiere Java 8/11/17 y `pip install pyspark`).
Repite el mismo lote Q1-Q4 de exp02_bigdata.py con PySpark: escalas k, nucleos (local[N]) y particiones de shuffle.
Genera resultados/exp02_spark_raw.csv  (columnas: k, filas, nucleos, shuffle_partitions, rep, ms, filas_por_s).
ADVERTENCIA: este script NO fue ejecutado en el entorno donde se elaboro el informe (pyspark no estaba instalado).
Uso:  ENTREGA=<carpeta entrega> python exp_spark_escalabilidad.py
"""
import csv, os, time
from pyspark.sql import SparkSession, functions as F

ENTREGA = os.environ.get("ENTREGA", os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
DATA = os.path.join(ENTREGA, "Spark", "data")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resultados"); os.makedirs(OUT, exist_ok=True)
ESCALAS, REPS = [1, 100, 1000, 5000], {1: 20, 100: 10, 1000: 7, 5000: 5}
CONFIGS = [(1, 1), (1, 4), (2, 2), (2, 4), (2, 8)]   # (nucleos, shuffle.partitions) = (W, P) del experimento en Python


def sesion(nuc, parts):
    return (SparkSession.builder.appName("EXP02").master(f"local[{nuc}]")
            .config("spark.sql.shuffle.partitions", str(parts)).config("spark.ui.enabled", "false")
            .config("spark.driver.memory", "4g").getOrCreate())


def lote(det):
    """Q1 tasa/violencia por distrito, Q2 turno, Q3 cobertura (grano distrito-dia), Q4 delito por zona."""
    q1 = (det.groupBy("id_distrito", "poblacion_aprox").agg(F.sum("num_denuncias").alias("n"),
          F.sum(F.col("num_denuncias") * F.col("es_violento")).alias("nv"))).collect()
    q2 = det.groupBy("id_turno").agg(F.sum("num_denuncias").alias("n"),
          F.sum(F.col("num_denuncias") * F.col("es_violento")).alias("nv")).collect()
    dd = det.groupBy("id_tiempo", "id_distrito", "id_cobertura").agg(F.sum("num_denuncias").alias("n"),
          F.max("patrullas_operativas").alias("pat"))
    q3 = dd.groupBy("id_cobertura").agg(F.count("*").alias("dias"), F.sum("n").alias("n"), F.sum("pat").alias("pat")).collect()
    q4 = det.groupBy("zona", "id_delito").agg(F.sum("num_denuncias").alias("n")).collect()
    return q1, q2, q3, q4


def main():
    out = open(os.path.join(OUT, "exp02_spark_raw.csv"), "w", newline="", encoding="utf-8")
    w = csv.writer(out); w.writerow(["k", "filas", "nucleos", "shuffle_partitions", "rep", "ms", "filas_por_s"])
    for nuc, parts in CONFIGS:
        sp = sesion(nuc, parts); sp.sparkContext.setLogLevel("ERROR")
        rd = lambda n: sp.read.option("header", True).option("inferSchema", True).csv(os.path.join(DATA, n + ".csv"))
        base = (rd("fact_denuncia_delito").join(rd("dim_distrito").select("id_distrito", "zona", "poblacion_aprox"), "id_distrito")
                .join(rd("dim_delito").select("id_delito", "es_violento"), "id_delito")
                .withColumn("patrullas_operativas", F.coalesce(F.col("patrullas_operativas"), F.lit(0)))
                .select("id_tiempo", "id_distrito", "id_turno", "id_delito", "id_cobertura", "num_denuncias",
                        "patrullas_operativas", "es_violento", "zona", "poblacion_aprox").cache())
        base.count()
        for k in ESCALAS:
            det = (base.crossJoin(sp.range(k).withColumnRenamed("id", "j"))
                   .withColumn("id_tiempo", F.col("id_tiempo") + F.col("j").cast("int") * 10000).drop("j"))
            det = det.repartition(parts).cache(); filas = det.count()
            lote(det)   # calentamiento
            for r in range(1, REPS[k] + 1):
                t0 = time.perf_counter(); lote(det); s = time.perf_counter() - t0
                w.writerow([k, filas, nuc, parts, r, round(s * 1000, 2), round(filas / s)])
            out.flush(); det.unpersist(); print(f"k={k} cores={nuc} parts={parts} ok", flush=True)
        sp.stop()
    out.close()


if __name__ == "__main__":
    main()
