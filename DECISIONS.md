# Registro de decisiones - v1.0 / 01-11-2026

| ID | Decisión | Justificación / alternativa |
| --- | --- | --- |
| D01 | Lambda | Snapshots batch y uso near real-time; Kappa exige replay de todos los maestros. |
| D02 | Parquet por fecha/snapshot; Gold mensual | Poda por fechas sin explosión de carpetas por organización. |
| D03 | Landing inmutable + SHA-256 | Reprocesamiento y auditoría; no corregir los originales. |
| D04 | Ordenar una copia para replay | Los 120 shards mezclan fechas; 119 retroceden respecto al máximo anterior. |
| D05 | Watermark 2 h propuesto + backfill | El umbral no está validado con llegadas productivas. No limita preservación en Landing. |
| D06 | Métricas v2 ausentes permanecen null | No simular ceros ni cobertura histórica inexistente. |
| D07 | Costos negativos identificados | Conservar neto crudo y separar certificación; falta validar si son ajustes legítimos. |
| D08 | FX USD=1 propuesto con flag | Los 160 registros USD tienen FX distinto de 1; confirmar con negocio. |
| D09 | requests usa unit=count | Mapeo medido; cpu_hours=hours y storage_gb_hours=gb_hours. |
| D10 | Upsert de totales absolutos | No sumar nuevamente un micro-lote reintentado. Recalcular períodos afectados. |
| D11 | NPS/CSAT pendientes de contrato | No asumir que nps_surveys es una respuesta individual 0-10. |
| D12 | Snapshots antes que SCD2 fabricada | El ZIP no trae historial de cambios de maestros. |

## Modelo de serving preliminar (diseño, no implementado)

- `org_daily_usage_by_service`: grano `(org_id, usage_date, service)`; conservar costo neto, costo certificado cuando aplique, requests conocidos y cobertura.
- Cassandra para consulta por organización y rango: partition key `(org_id, usage_month)`; clustering `(usage_date, service)`. Consultar los meses necesarios y unir resultados en la aplicación, sin `ALLOW FILTERING`.
- Top-N de servicios en 14 días: leer el rango acotado y sumar/ordenar los seis servicios en la aplicación. Alternativa futura: tabla preagregada por ventana; no prometer `GROUP BY` arbitrario de Cassandra.
- Tickets: grano `(org_id, date, severity)` y bucket mensual. `sla_breach_rate = breached / tickets_with_known_sla`; CSAT promedio sobre válidos conocidos. Un ticket sin resolución sigue abierto; no se imputa resolución.
- Revenue: `(org_id, month)`, pendiente de créditos, impuestos y FX; facturación no debe multiplicarse por joins con eventos.
- GenAI: `(org_id, date)`, con `tokens_known_count` y disponibilidad. Evitar imputar tokens a eventos v1.
- Flags de anomalía iniciales: negativos y fallos de dominio. MAD/percentiles por organización/servicio tras reunir historia suficiente; no se declara un score entrenado ni umbral de spike validado.

## Preguntas abiertas

Integrantes, repositorio y canal; créditos nulos y signo; base de impuestos; escalas NPS/CSAT; definición de costo certificado; objetivo real de latencia y tardanza; versiones Spark/JDK; asignación de roles y aprobación de retenciones.
