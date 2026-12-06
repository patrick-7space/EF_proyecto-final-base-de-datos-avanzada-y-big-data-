# Experimento RE6 – Grupo 5 (Caso 4, Seguridad ciudadana)
Ejecutar desde esta carpeta, con `ENTREGA` apuntando a la carpeta `entrega` del proyecto:

    pip install pandas numpy psutil
    export ENTREGA=/ruta/a/entrega
    python3 automatizacion_pipeline.py        # pipeline automatizado (17 verificaciones)
    python3 exp01_bi.py all                   # EXP-01 (ETL y consultas OLAP)  ~15 min
    python3 exp02_bigdata.py                  # EXP-02 (procesamiento particionado)
    python3 exp03_comparativo.py              # EXP-03 (comparación de motores)
    python3 resumen_y_graficos.py             # tablas resumen y figuras
    python exp_spark_escalabilidad.py         # EXP-02 con Spark (NO ejecutado aún; requiere Java + pyspark)

`resultados/` contiene los CSV crudos, tablas resumen, logs y figuras usados en el informe (medidos el 06/12/2026, 2 vCPU, 8 GB, Python 3.13.18, SQLite 3.53.1, pandas 3.0.5).
