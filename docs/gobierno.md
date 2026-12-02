# Gobierno y operación

Responsable técnico y custodio de la demo: Matías Dorrego. FinOps, Soporte y Producto son roles de validación de negocio propuestos; no se inventan integrantes ni aprobaciones.

| Activo | Responsable | Sensibilidad | Control ejecutado | Evidencia | Acceso y retención propuesta |
|---|---|---|---|---|---|
| Landing | Responsable técnico | Identificadores y PII sintética | SHA-256 antes y después | landing_manifest.json | Escritura bloqueada por aplicación; 180 días, sin borrado automático |
| Bronze batch | Responsable técnico | Email y snapshots sintéticos | Esquema explícito, claves y conteos | summary.json | Técnico; 90 días propuestos |
| Bronze auditoría | Responsable técnico | Payload completo sintético | Conservación, ruta y hash | stream_progress.json | Técnico; 90 días propuestos |
| Silver | Responsable técnico y validador de dominio propuesto | Datos conformados | Claves, unidades, costo y referencias | tests.json, quarantine_samples.json | Técnico; 180 días propuestos |
| Gold y Cassandra | Custodio técnico y FinOps propuesto | Métricas por org_id, sin emails/nombres | Grano, totales y digest readback | cassandra_results.json | Lectura de consumo; 13 meses propuestos |
| Quarantine | Custodio técnico | Payloads potencialmente sensibles | Reglas, motivo y ejemplos | Parquet y muestras JSON | Restringido; 90 días propuestos |

Linaje: archivo y SHA-256 -> payload + event_id -> Bronze -> Silver por event_date -> Gold org/servicio/día -> clave Cassandra. Cada documento corresponde a una versión Git y a evidencias de ejecución. Metadatos técnicos: ingest_ts UTC, source_file, source_sha256, contract_version, claves, particiones y listas de flags. Los checkpoints contienen el progreso y el estado específico de cada consulta.

Controles operativos: si falla la lectura CSV o aparecen claves maestras ambiguas, bloquear promoción; si falla Spark, conservar la última salida promovida; si falla Cassandra, registrar error y reintentar los upserts absolutos. El proceso devuelve código distinto de cero ante fallos. El estado global de una publicación Cassandra no es transaccional.

Seguridad implementada: datos docentes sintéticos; Cassandra ligado a localhost; secretos excluidos de Git; Gold sin nombres ni correos. El nodo local no usa autenticación: su alcance es loopback dentro de la demo. RBAC central, cifrado administrado, auditoría de accesos y borrados por retención no están desplegados. Son controles de producción pendientes, no capacidades acreditadas.

Alertas propuestas: conciliación distinta de cero, duplicados inesperados, JSON inválido, tasa de quarantine, cobertura descendente, consultas fallidas y latencia. Hoy existen métricas/logs y asserts; no un sistema automático de alertas. Las retenciones son políticas propuestas y no tareas de borrado ejecutadas.
