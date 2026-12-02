# Cloud Provider Analytics

Segunda entrega de Minería de Datos II, ISTEA. Matías Dorrego. Límite: **18/11/2026, 19:00 Argentina**. Profesor Diego Mosquera.

Implementación real con PySpark y Apache Cassandra, continuando el historial Git de la primera entrega. Incluye código, datos oficiales, Parquet generado, CQL, resultados y pruebas.

## Revisar la entrega sin instalar

- `docs/Segunda_Entrega_Mineria_Datos_II.pdf`: informe para evaluación.
- `artifacts/datalake/`: Bronze, Silver, Gold y quarantine generados.
- `evidence/entrega2/summary.json`: conteos y tiempos; `stream_progress_initial.json` conserva los micro-lotes iniciales.
- `evidence/entrega2/cassandra_results.json`: consultas y readback real.
- `evidence/entrega2/tests.json` y `rerun_idempotency.json`: pruebas.
- `docs/Guia_Defensa_Mineria_Datos_II.pdf`: material personal de estudio.

## Quickstart Linux x86_64 o WSL2

Requisitos: Python 3.12, Internet para la instalación inicial, unos 2 GB libres y 4 GB de RAM disponibles. Stack validado: Spark 3.5.7, Cassandra 5.0.6, driver 3.29.3, Java 17.0.9. El Java de la demo se instala mediante jdk4py.

Desde la carpeta del proyecto:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-demo.txt
python jobs/demo_local.py --tests
```

El último comando descarga y verifica la distribución oficial de Cassandra, inicia el servidor en loopback, ejecuta el pipeline dos veces, corre las pruebas y detiene Cassandra. Debe terminar con `tests PASS` y generar `run/evidence/tests.json` con `status: PASS`. `run/` contiene la nueva ejecución; `evidence/entrega2/` y `artifacts/` conservan la versión entregada.

Alternativa Colab: abrir `notebooks/Entrega2_Colab.ipynb`, subir el ZIP completo y ejecutar las celdas en orden. Las ejecuciones acreditadas se realizaron en Linux; no se acredita ejecución en una sesión de Colab.

Con Java 17 y Cassandra ya disponible en localhost:9042:

```bash
python -m pip install -r requirements.txt
python jobs/pipeline.py
python jobs/pipeline.py
python tests/integration.py
```

`infra/compose.yaml` permite iniciar Cassandra con `docker compose -f infra/compose.yaml up -d --wait`. El servidor verificado se ejecutó desde la distribución oficial; Compose se ofrece como alternativa y no fue ejecutado en este entorno.

## Astra y alcance de la validación

Se probó **Apache Cassandra local real**, RF=1 y LOCAL_ONE. La consigna §6.2 habilita Cassandra/AstraDB; §6.4 menciona específicamente AstraDB. **No hay ejecución acreditada en AstraDB**. Si el docente exige ese destino, repetir el serving allí.

La conexión Astra está preparada en `serving.py`: crear el keyspace desde su portal y definir `ASTRA_TOKEN`, `ASTRA_SCB` y `CASSANDRA_KEYSPACE` fuera de Git. El script usa LOCAL_QUORUM y omite CREATE KEYSPACE en Astra. Esta modalidad no se probó con una cuenta remota. Ver `config/.env.example`.

## Cómo funciona

Lambda acotada: cuatro CSV batch a Bronze; replay cronológico derivado de 120 JSONL; dos consultas Structured Streaming, una de auditoría y otra con watermark de dos horas y deduplicación por event_id. Silver/Gold se reconstruyen en batch al terminar `availableNow`; luego se publican totales absolutos por clave Cassandra. No es un servicio continuamente encendido.

Los originales se conservan por hash. Las columnas crudas permiten auditar casts. Ausencia v1 no equivale a cero. `daily_cost_usd` suma costos elegibles >= -0,01; `observed_daily_cost_usd` conserva todos los costos numéricos. No son revenue ni facturas certificadas. Valor sin unidad invalida esa medida de uso; mantiene un costo válido.

Quarantine registra incidencias, por lo que puede coexistir con Silver para conservar las métricas utilizables. No sumar sus filas a Silver como conjuntos excluyentes. `--backfill` recupera tardíos desde el Bronze de auditoría y deduplica globalmente por event_id. La prueba controlada demuestra esta recuperación.

Mart: una fila por organización, servicio y fecha UTC. Partition key Cassandra `(org_id, service, usage_month)` y clustering `usage_date DESC`: hasta 31 filas por partición. DDL y consultas ejecutadas en `infra/schema.cql` y `infra/queries.cql`. No se usa ALLOW FILTERING en consumo. Los conteos y lecturas globales del verificador son controles extraordinarios de esta muestra pequeña.

## Operación y límites

- Un escritor por directorio; snapshots preparados antes de promover. No hay transacción distribuida entre Spark y Cassandra ni publicación atómica de todo el mart.
- Checkpoint exclusivo por consulta. No borrarlo para continuar la misma consulta. Para reconstruir, usar un nuevo `--run-dir run_nuevo`; las rutas de los checkpoints originales no son portables. El paquete lleva muestras como evidencia, no checkpoints para reanudar en otra PC.
- Snapshots batch completos en esta demo; historia de maestros, borrados en serving y retractions quedan pendientes. No se fabrica SCD2 con un solo snapshot.
- Dos particiones de shuffle y coalesce(1) en snapshots son decisiones para la muestra. No son parámetros de producción.
- El mart pequeño se transfiere mediante driver y toLocalIterator; escalar con conector o foreachPartition. RF=1 no demuestra alta disponibilidad.
- MAD detecta candidatos descriptivos a revisión; no hay etiquetas ni precisión/recall de un clasificador.
- `--skip-serving` es para desarrollo y no constituye la entrega completa.
- No se halló feedback docente concreto de la primera entrega. Se registra evolución técnica, sin inventar devoluciones ni aprobaciones.

## Qué subir

Subir el ZIP completo y el informe PDF por el canal de cursada. La guía de defensa es de uso personal. El ZIP externo incorpora `repository.bundle`; `git clone repository.bundle cloud-provider-analytics` reconstruye el historial. No se creó repositorio remoto ni se envió la entrega a terceros. Si la plataforma exige URL de Git, alojar allí el contenido o bundle y comprobar acceso docente.

Ver decisiones en `DECISIONS.md`, gobierno en `docs/gobierno.md` y prioridades hacia el final del 09/12 en `docs/backlog_final.csv`. Fuentes: consigna §§6,8,9.2; planificación 2C2026; dataset docente; diseño v1; documentación oficial Spark/Cassandra.
