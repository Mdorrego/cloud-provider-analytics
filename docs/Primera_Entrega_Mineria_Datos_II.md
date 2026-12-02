# Cloud Provider Analytics

## Primera entrega - Minería de Datos II

ISTEA - 2C 2026 - Profesor Diego Mosquera

Versión 1.0 / 01-11-2026


## 1. Problema, alcance y criterios de éxito

Primera entrega: diseño y fundación de datos

Cloud Provider Analytics propone una plataforma para integrar el uso de servicios cloud, la facturación y el soporte de 80 organizaciones. El problema es combinar datos de distinta frecuencia y calidad para obtener indicadores comparables, trazables y consultables.


| Usuario | Pregunta principal | Salida prevista |
| --- | --- | --- |
| FinOps | ¿Cuánto cuesta cada servicio por organización y día? ¿Qué costos requieren revisión? | Costo neto, requests y flags por org./fecha/servicio. |
| Soporte | ¿Cómo evolucionan tickets críticos, incumplimientos de SLA y CSAT? | Tickets diarios por severidad, tasa de SLA y CSAT conocido. |
| Producto | ¿Cómo se usan los servicios? ¿Cuántos tokens GenAI y cuánto carbono se registran? | Uso y métricas v2 con indicadores de cobertura. |


### Objetivos medibles propuestos


- Trazar el 100 % de los 127 archivos de Landing mediante ruta, tamaño y hash; conservar sus bytes.
- Clasificar cada evento como aceptado o con incidencias, conciliando entrada = aceptados + rechazados según regla; nunca perder silenciosamente un registro.
- Diseñar un objetivo de frescura <= 5 minutos desde disponibilidad del archivo hasta Gold, a validar en el MVP. No es una latencia ya medida.
- Responder costos y requests por org./servicio/rango de fechas; prever Top-N de servicios a 14 días y las consultas de soporte, revenue y GenAI.
- Reejecutar sin duplicar event_id y demostrar igualdad de conteos/totales al implementar el pipeline. En esta entrega se valida solo la referencia batch local.


### Estado y límites de esta versión

Se ejecutaron lectura completa, perfil y agregación local equivalente a MapReduce. Spark, Parquet, streaming, Cassandra y tableros están diseñados; su ejecución corresponde a la siguiente etapa. La muestra no requiere un clúster por tamaño: el valor de Big Data se fundamenta en la arquitectura evolutiva y el requisito de velocidad.

Versión 1.0 - 01/11/2026. Fecha original de la primera entrega: 07/10/2026, 19:00 (según consigna). Esta versión no acredita una presentación en esa fecha. Integrantes y canal de entrega: por completar según la cursada.


## 2. Inventario y perfil real de las fuentes

Barrido completo; no se utilizaron estimaciones para los conteos

47.312 registros: 4.112 filas CSV y 43.200 eventos. Landing ocupa 13.235.421 bytes (~12,62 MiB). Los eventos abarcan del 03/07/2025 al 31/08/2025 (UTC). Las frecuencias futuras de los snapshots son propuestas, no propiedades observadas de la muestra.


| Fuente | Filas | Grano / clave | Frecuencia | Perfil / uso |
| --- | --- | --- | --- | --- |
| customers_orgs.csv | 80 | Una organización (org_id) | Snapshot; actualización diaria propuesta | Dimensión de clientes; 11 nps_score vacíos. |
| users.csv | 800 | Un usuario (user_id) | Snapshot; diaria propuesta | Actividad y roles; 139 last_login vacíos. |
| resources.csv | 400 | Un recurso (resource_id) | Snapshot; diaria propuesta | Servicio y región; 83 tags_json vacíos. |
| support_tickets.csv | 1.000 | Un ticket (ticket_id) | Snapshot; diaria propuesta | 240 sin resolved_at; 254 sin csat. |
| marketing_touches.csv | 1.500 | Una interacción (touch_id) | Snapshot; diaria propuesta | Sin vacíos observados; dominio auxiliar. |
| nps_surveys.csv | 92 | Org. + fecha de encuesta | Snapshot temporal; diaria propuesta | 19 puntajes y 10 comentarios vacíos; escala pendiente. |
| billing_monthly.csv | 240 | Una factura (invoice_id) | Mensual: junio-agosto 2025 | 137 credits vacíos; USD/ARS/EUR. |
| usage_events_stream/*.jsonl | 43.200 | Un evento (event_id) | 120 archivos de 360 eventos; replay propuesto | 60 días; v1/v2; nulos, texto y costos negativos. |

Claves y relaciones: 0 duplicados en las claves candidatas de las ocho fuentes; 0 claves ausentes y 0 referencias org_id huérfanas. Todos los resource_id de eventos existen; org_id, servicio y región coinciden con el maestro. Es evidencia del dataset actual, no garantía para nuevas cargas.


### Tipos y trazabilidad

CSV se lee inicialmente como texto. El contrato propone identificadores String; fechas Date; timestamp UTC; booleanos con true/false controlados; números Decimal; schema_version Integer. tags_json se conserva crudo y se interpreta como lista en Silver. El diccionario adjunto cubre todas las columnas y registra nulos y tipos observados.

Cada archivo tiene SHA-256 en evidence/profile/landing_manifest.json. El perfil completo, las distribuciones y el rango temporal por shard se conservan junto con los scripts que los regeneran.


## 3. Arquitectura v1 y elección del patrón

Lambda: batch de maestros y facturación + streaming de eventos


```mermaid
flowchart TD
    L["Landing: CSV y JSONL inmutables"] --> B["Ingesta batch PySpark"]
    L --> R["Replay cronológico derivado"]
    R --> T["Structured Streaming y checkpoint"]
    B --> Z["Bronze Parquet + metadatos"]
    T --> Z
    Z --> S["Silver: tipos, joins y calidad"]
    S --> G["Gold: FinOps, Soporte y Producto"]
    G --> C["Cassandra / AstraDB query-first"]
    C --> V["Consumo y analítica"]
    Z --> Q["Quarantine y registro de incidencias"]
    S --> Q
    L --> F["Backfill batch y conciliación"]
    F --> S
    O["Gobierno, seguridad, linaje y observabilidad"] -.-> Z
    O -.-> G
```

Patrón elegido: Lambda. Los CSV llegan como snapshots/lotes y los eventos requieren baja latencia. Ambos caminos convergen en modelos Silver/Gold con las mismas reglas; el batch también permite reconstruir la historia y corregir tardíos. Kappa exigiría convertir maestros y facturación a streams; batch exclusivo no cubriría near real-time.


| V | Evidencia / necesidad | Decisión de arquitectura |
| --- | --- | --- |
| Volumen | 13.235.421 bytes en Landing (~12,62 MiB); 47.312 filas entre CSV y eventos | La muestra cabe en una PC. Diseñar Parquet y escalado horizontal para crecimiento; no afirmar que el volumen actual exige un clúster. |
| Velocidad | 720 eventos/día histórico en promedio; llegada real no medida | Structured Streaming con micro-lotes para necesidad near real-time; replay permite probar latencia sin inventar throughput productivo. |
| Variedad | 7 CSV + JSONL; 6 servicios; datos maestros, transacciones y eventos | Esquemas por fuente, contrato v1/v2 y capas de conformado. |
| Veracidad | Nulos, números como texto, costos negativos y ambigüedad FX | Controles por campo, quarantine, trazabilidad y bloqueo de métricas no certificadas. |
| Valor | Costos y consumo, SLA/CSAT, tokens y carbono | Marts por dominio y consultas acotadas en Cassandra; cobertura visible en consumo. |

Entorno propuesto: PySpark y Structured Streaming en Colab para la demo; directorios locales durante la sesión y fuente original preservada en Drive. Parquet como intermedio; Cassandra/AstraDB como serving futuro. HDFS/almacenamiento de objetos representa la evolución de escala; YARN, la gestión de recursos en un despliegue distribuido. No se despliegan HDFS/YARN en esta entrega.


## 4. Data Lake: contrato, zonas y promoción

Diseño propuesto; no hay escrituras Parquet declaradas como ejecutadas


| Zona | Contenido / formato | Partición / organización | Retención propuesta |
| --- | --- | --- | --- |
| Landing | CSV/JSONL originales; sin reescritura | Misma estructura del ZIP; manifiesto SHA-256 | Conservar durante todo el proyecto; después, 180 días propuestos. |
| Bronze | Parquet; grano de origen; tipificación y columnas técnicas | Eventos: ingest_date; CSV: snapshot_date; billing: billing_month | 90 días propuestos; originales siempre recuperables. |
| Silver | Parquet; datos conformados y flags de calidad | Eventos: event_date; maestros: snapshot_date; facturas: billing_month | 180 días propuestos; historial de snapshots. |
| Gold | Parquet; marts con grano de negocio | event_month en uso diario; billing_month en revenue | 13 meses propuestos; borrado solo con respaldo y revisión. |
| Quarantine | Parquet con motivo, payload/ruta e identificador | source_name + ingest_date | 90 días propuestos; acceso restringido; reingreso controlado. |

Naming: datalake/{zona}/{fuente}/{columna_particion}=AAAA-MM-DD/part-*.parquet; fuentes y columnas en snake_case. Ejemplo: datalake/silver/usage_events/event_date=2025-07-18/. Evitar particionar por org_id o event_id. Gold usa mes para no fragmentar la muestra; ajustar por volumen medido.


### Metadatos y control de archivos

Añadir ingest_ts, source_file, batch_id, file_sha256, contract_version y quality_flags. Distinguir tiempo de evento, fecha de ingestión y snapshot_date. Objetivo de archivo en escala: 64-128 MiB tras medición; la demo puede usar archivos menores y coalesce controlado. Las retenciones son decisiones de diseño sujetas a validación, no borrados ejecutados.


### Reglas de promoción


- Landing -> Bronze: verificar hash/esquema, leer con contrato explícito, registrar fallos de parsing y conservar valores crudos. Reconciliar conteos y archivos; idempotencia de lote por hash + fuente.
- Bronze -> Silver: validar claves y fechas; deduplicar event_id; convertir números con fallback a null + flag; normalizar catálogos y enriquecer con maestros. Incidencias se registran en quarantine con regla y severidad.
- Silver -> Gold: publicar solo métricas aptas, con conteos de cobertura y versión de reglas. La falta de unit invalida el uso, sin descartar un costo correctamente informado. Los costos negativos quedan identificados y el costo neto observado se diferencia del certificado.
- Gold -> serving: validar grano único y conciliación; publicar métricas absolutas por clave con upsert. Conservar último resultado válido si falla la promoción.

Esquema v1/v2: usar un superset. carbon_kg y genai_tokens permanecen null cuando no existen; reportar availability/coverage. No convertir automáticamente ausencia en cero. Para maestros, guardar snapshots; no fabricar SCD2 histórica con un único snapshot.


## 5. Procesamiento batch y streaming

Lógica MapReduce ejecutada como referencia; stream propuesto


### Batch de maestros y facturación (PySpark propuesto)

Leer CSV con esquema explícito; añadir metadatos y escribir Bronze particionado por snapshot o mes. Silver normaliza tipos y catálogos; hace joins sin multiplicar el grano. Revenue requiere resolver credits nulos/signo y FX antes de certificar una fórmula. USD con FX distinto de 1 se marca; la política propuesta usa FX=1 para USD.


### Referencia batch sobre el histórico de eventos


| Fase | Transformación | Equivalente Spark previsto |
| --- | --- | --- |
| Map | Emitir ((org_id, fecha UTC, service), costo Decimal, requests aptos, flags). | select / withColumn / validaciones |
| Shuffle | Agrupar por la clave; no mezclar unidades de distintas métricas. | groupBy(org_id, usage_date, service) |
| Reduce | Sumar costo neto crudo, requests de metric=requests y unit=count; contar cobertura y flags. | agg(sum, count); salida Parquet Gold al implementar |

Evidencia local: 43,200 eventos -> 11,050 grupos. Suma de costo de entrada = suma de salida = 147433.9778 USD. Se conservaron costos negativos con flag. Este resultado es exploratorio y no certifica facturación ni constituye un mart Spark.


### Streaming de archivos JSONL (Structured Streaming propuesto)


- Preservar primero los 120 shards originales. Crear una copia derivada ordenada por timestamp y event_id para alimentar micro-lotes cronológicos. Publicar cada archivo al directorio observado solo al terminar de escribirlo.
- Usar readStream con esquema superset, source_file y checkpointLocation exclusivo; limitar archivos por disparo para la demo. Convertir timestamp UTC y separar parsing/clave inválida antes de métricas.
- Watermark inicial propuesto: 2 horas de event time, a ajustar con tardanza medida. Deduplicación por event_id dentro de la ventana; usar ledger/claves de Gold y backfill para cubrir duplicados fuera de la ventana.
- Los shards originales mezclan hasta 60 días. La demo cronológica no prueba tardanza productiva: inyectar tardíos controlados y reconstruir fechas afectadas desde Landing. Recalcular totales absolutos antes de publicar upserts; evitar incrementos repetidos en foreachBatch.
- Si termina la sesión Colab, reconstruir desde Landing; el checkpoint local solo cubre reinicios dentro de esa sesión. No se declara exactamente una vez de extremo a extremo sin pruebas.


## 6. Calidad y trazabilidad de requisitos

Controles derivados de los hallazgos; correspondencia con §5.2 de la consigna


| ID | Hallazgo medido | Tratamiento propuesto |
| --- | --- | --- |
| F01 | 1.309 values como texto; 0 fallos de conversión | Castear con Decimal y conservar value_raw; no confundir texto con invalidez. |
| F02 | 877 value nulos; 2.075 unit nulas | 2.038 eventos tienen value sin unit. Excluir la métrica de uso, conservar el costo válido y medir cobertura. |
| F03 | 211 costos < -0,01 USD; rango -154,4608 a 317,4308 | Marcar y revisar ajustes vs. error. Separar costo neto observado de costo certificado; no borrar ni truncar. |
| F04 | 10.800 eventos v1; 32.400 v2 | carbon_kg ausente en v1; genai_tokens solo en GenAI v2: 3.132 valores presentes. Ausencia no equivale a cero. |
| F05 | 119 de 120 shards retroceden respecto al máximo temporal anterior | El orden por nombre no es orden de evento. Replay cronológico derivado y backfill batch para tardíos. |
| F06 | 160 facturas USD tienen exchange_rate_to_usd distinto de 1 | Aplicar FX=1 a USD como política propuesta, con flag; no certificar revenue hasta validar semántica de credits y FX. |
| F07 | 40 CSAT fuera de 1-5; 1 NPS de organización >100 | Los rangos son supuestos explícitos. Confirmar escala y aislar indicadores; no imputar valores sin autorización de negocio. |


| Req. | Requisito | Componente / evidencia | Estado |
| --- | --- | --- | --- |
| R01 | Problema, usuarios y objetivos medibles | Documento §1; preguntas y metas de diseño | Diseñado |
| R02 | Justificación Big Data / 5V | Documento §3; evidencia de escala real y decisiones | Medido + diseñado |
| R03 | Inventario y perfil inicial | §2; source_profile.json; data_dictionary.csv | Ejecutado |
| R04 | Arquitectura de alto nivel | §3; arquitectura_v1.svg y .mmd | Diseñado |
| R05 | Patrón justificado | §3; Lambda con batch de maestros y stream de eventos | Decidido |
| R06 | Matriz requisitos / componentes / 5V | Esta matriz + tabla 5V; docs/requirements_matrix.csv | Documentado |
| R07 | Diseño del Data Lake | §4; config/project.json; contrato de datos | Diseñado |
| R08 | Flujos batch y streaming con herramientas | §5; PySpark/Structured Streaming propuestos | Diseñado |
| R09 | MapReduce o equivalente conceptual | §5; jobs/batch_reference.py + conciliación | Ejecutado localmente |
| R10 | Supuestos, riesgos y mitigaciones | §7; DECISIONS.md | Documentado |
| R11 | Esfuerzo, roles y recursos | §7; plan de 30 horas-persona | Estimado |
| R12 | Repo inicial, README y evidencia | Scripts, datos originales, logs, Git bundle | Preparado; publicar URL |


## 7. Gobierno, riesgos y plan inicial

Responsabilidades por rol; asignación nominal pendiente

Gobierno mínimo: ingeniería custodia Landing/ingesta; referente FinOps valida moneda y ajustes; referente de Soporte valida SLA y CSAT; calidad mantiene contratos y reglas. Acceso mínimo por rol: escritor técnico en Bronze/Silver, lectura de marts para consumo. Usuarios/email, comentarios y nombres quedan fuera de los marts de costos; no almacenar secretos en Git.

Observabilidad propuesta: manifiesto por lote, conteos leídos/aceptados/rechazados, fallos de cast, duplicados, retraso, cobertura por métrica y conciliación de costos. Linaje: source_file + hash -> batch_id -> tabla/partición -> versión Gold. Para eventos tardíos, registrar rango de fechas reconstruido.


| Nivel | Riesgo | Mitigación |
| --- | --- | --- |
| Alto | Watermark elimina historia desordenada | Preservar Landing, replay derivado ordenado; backfill batch y conciliación por fecha. |
| Alto | Revenue incorrecto por credits/FX | Confirmar signo y nulos; FX USD=1 propuesto; no presentar revenue certificado. |
| Alto | Doble conteo o pérdida en reinicios | Claves estables; checkpoint exclusivo; recomputar particiones afectadas y upsert absoluto. |
| Medio | Snapshot actual aplicado al pasado | Join por snapshot disponible y advertir falta de historia; SCD2 solo al recibir cambios reales. |
| Medio | Colab pierde disco/checkpoints | Demo en sesión; conservar fuentes y salidas; reconstrucción batch entre sesiones. No prometer recuperación transparente. |
| Medio | Archivos pequeños / particiones calientes | No particionar por org_id/event_id; compactar Parquet; bucket mensual en Cassandra. |
| Medio | Capacidad, versiones y equipo sin validar | Fijar stack Spark/JDK en entorno de cursada; asignar integrantes y probar antes de segunda entrega. |


| N.º | Trabajo | Rol | Horas | Resultado esperado |
| --- | --- | --- | --- | --- |
| 1 | Validar contrato y decisiones abiertas | Datos / referente de negocio | 4 h | Diccionario y criterios acordados |
| 2 | Revisar arquitectura, zonas y trazabilidad | Arquitectura / ingeniería | 6 h | Diseño v1 consistente |
| 3 | Reproducir perfil y flujo batch de referencia | Ingeniería de datos | 8 h | Logs, manifiesto y conciliación |
| 4 | Revisar calidad, replay y modelo de serving | Calidad / analítica | 4 h | Reglas y consultas definidas |
| 5 | Documentar, versionar y preparar defensa | Todos los roles | 4 h | README y entrega revisados |
| 6 | Reserva de correcciones | Todos los roles | 4 h | Feedback priorizado |

Total preliminar: 30 horas-persona, incluida reserva; estimación para fundación y revisión, no para el MVP completo. Una persona puede asumir varios roles. Recursos: equipo/Colab de 2-4 vCPU y 4-8 GB RAM como punto de partida; dataset local de 13,2 MB; acceso posterior a Cassandra/AstraDB y repositorio. Versiones de Spark/JDK y capacidad se validan antes de implementar.


## 8. Evidencias y preparación de la entrega

Qué está terminado y qué necesita una decisión del equipo


| Estado | Resultado |
| --- | --- |
| Resuelto | Consigna, planificación y dataset identificados; fuentes completas leídas. |
| Resuelto | Perfil de las ocho fuentes, hashes, claves y relaciones; código de referencia con conciliación. |
| Resuelto | Diseño v1, 5V, Data Lake, flujos, matriz, diccionario, riesgos y plan inicial. |
| Pendiente de entrega | Completar integrantes y modalidad; alojar el repositorio en el canal acordado y probar acceso docente. |
| Pendiente de validación | Confirmar escala NPS/CSAT, créditos/FX, SLA objetivo y ventana de tardanza; incorporar feedback real. |
| Etapa siguiente | Implementar Spark/Parquet/streaming, quarantine operativa, Gold y carga/consultas Cassandra; no se declaran ejecutados. |


### Reproducibilidad y artefactos incluidos


- README con tres comandos reproducibles. jobs/prepare_landing.py preserva archivos existentes si coinciden; rechaza sobrescrituras diferentes.
- jobs/profile_sources.py genera inventario, tipos observados, claves, nulos, hashes y rangos temporales. jobs/batch_reference.py genera agregados y conciliación Decimal.
- docs/: documento Markdown y PDF, arquitectura SVG/Mermaid, diccionario de datos CSV, matriz CSV y plan de correcciones. config/project.json y DECISIONS.md hacen explícitos los supuestos.
- evidence/: perfiles, agregación, logs, inventario Git y comprobación de integridad. data/source/: ZIP original; no es necesario modificar el dataset.
- El paquete incluye un Git bundle con un commit inicial. Puede clonarse localmente y subirse luego al repositorio acordado. No se creó ni se publicó un repositorio remoto.


### Plan de correcciones posterior al feedback

No se encontró feedback docente ni una entrega previa del equipo en las carpetas consultadas. Se adjunta una plantilla con prioridad, observación, responsable, fecha objetivo y evidencia esperada. No se inventan devoluciones ni fechas de aprobación.


### Fuentes y referencia de evaluación


- [Consigna del proyecto, v1.0, 03/08/2026; secciones 5, 8 y 9.1](https://drive.google.com/file/d/1QYbozOeRe00IduVfMnNFNlXCkrW4ahbx/view?usp=drivesdk)
- [Planificación académica, v1.0, 31/07/2026; secciones 4.2 y 8](https://drive.google.com/file/d/1a64xOAl1mV5U6p1DtBXCBZ4IrRmuledo/view?usp=drivesdk)
- [Dataset docente y README.txt del archivo original](https://drive.google.com/file/d/19h2aPw2dpY4u6CiOufDs-iy0hOv5RfoT/view?usp=drivesdk)

La consigna exige diseño conciso, diagrama, matriz, plan y repositorio con evidencia mínima; no pide un pipeline completo en la primera instancia. Se cubren sus doce puntos de alcance. Antes de presentar: completar identificación del equipo, acordar pendientes de negocio, publicar el repositorio y confirmar recepción por el canal de cursada.
