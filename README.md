# Cloud Provider Analytics - Primera entrega

ISTEA - Minería de Datos II - 2C 2026 - Profesor Diego Mosquera.
Versión 1.0, preparada el 01/11/2026. Fecha original de la consigna: 07/10/2026 a las 19:00.
Integrantes y modalidad: completar según cursada. No se acredita presentación previa.

## Alcance y estado

Diseño v1 completo y evidencia mínima real: lectura de 127 archivos, perfil de 47.312 filas y referencia batch MapReduce. Spark, Parquet, streaming, Gold y Cassandra son propuestas pendientes de implementación. No se publicó un repositorio remoto.

## Ejecutar desde cero

Requiere Python 3.10+; se ejecutó con Python 3.12.14. Solo biblioteca estándar, sin dependencias pip para las evidencias.
Desde la raíz del proyecto, ejecutar en orden:

```bash
python3 jobs/prepare_landing.py
python3 jobs/profile_sources.py
python3 jobs/batch_reference.py
```

En Windows puede usarse `python` en lugar de `python3`.
El ZIP original se incluye en `data/source/`. La extracción preserva bytes y no sobreescribe un archivo existente distinto. Volver a ejecutar con los mismos datos es seguro. Landing no se edita.

## Resultado esperado

- Perfil: 7 CSV (4.112 filas), 120 JSONL (43.200 eventos), 13.235.421 bytes en Landing.
- Versiones de eventos: v1=10.800; v2=32.400. 0 duplicados por event_id en esta muestra.
- 1.309 value como texto convertibles; 877 value nulos; 2.038 unit ausentes con value; 211 costos menores que -0,01.
- Referencia batch: 11.050 grupos y suma neta cruda 147433.9778 USD, conciliada entre entrada y salida. No es revenue ni costo certificado.
- requests se toma de metric=requests, unit=count y value numérico. Las métricas desconocidas permanecen vacías; no se imputan ceros.

## Estructura

| Ruta | Contenido |
| --- | --- |
| docs/ | Diseño Markdown/PDF, arquitectura SVG/Mermaid, diccionario, matriz, correcciones |
| data/source/ | ZIP docente original |
| data/raw/ | Landing regenerable, excluido del versionado |
| jobs/ | Extracción, perfil y referencia batch |
| evidence/ | Resultados, hashes, logs y verificación |
| config/ | Diseño externalizado sin credenciales |
| DECISIONS.md | Patrón, calidad, serving y decisiones abiertas |
| notebooks/, infra/, tests/ | Reservados para la segunda etapa; sin implementación ficticia |

## Convenciones y operación

snake_case; timestamps UTC; claves naturales sin renombrar su significado; prefijos de zonas explícitos; código separado de configuración. `config/project.json` registra propuestas y rutas; los scripts reciben rutas por CLI (`--help`).
La extracción rechaza sobreescrituras distintas. Los otros comandos solo leen Landing y regeneran sus directorios de evidencia. Para repetir en limpio, puede borrarse únicamente `data/raw/` y los directorios de salida generados, preservando `data/source/`; no es necesario borrar checkpoints porque esta entrega no los crea.
Si faltan datos, ejecutar primero la extracción. Si difiere el hash de un archivo ya existente, conservar esa copia y usar otro `--destination` para revisar el cambio. No editar el original para hacer pasar controles.

## Validación realizada

Lectura completa sin JSON malformado, conciliación de claves/relaciones, conservación de hashes de los originales y comprobación Decimal de costos y conteos. `evidence/execution.log` conserva la ejecución; `evidence/verification.json`, las verificaciones finales. No se ejecutaron Spark, servicios cloud ni CQL.
No hay pruebas unitarias de un pipeline aún no construido; la prueba de integración disponible es regenerar las evidencias y cotejar conteos, hashes y conciliaciones.

## Repositorio versionado y publicación

El paquete incluye `repository.bundle` fuera de esta carpeta. Desde su directorio:

```bash
git clone repository.bundle cloud-provider-analytics
```

El bundle tiene un commit inicial, README y evidencia. También puede inicializarse Git al extraer esta carpeta si no se utiliza el bundle. Publicar en el repositorio acordado y verificar acceso docente es un paso pendiente del equipo; no existe una URL remota verificada.

## Próxima etapa

Confirmar pendientes de negocio y feedback, fijar versiones de Spark/JDK, implementar tres fuentes batch y stream, calidad/quarantine, Silver, mart FinOps, AstraDB, dos consultas y prueba de idempotencia según segunda entrega. El plan de correcciones queda abierto hasta recibir observaciones reales.

## Fuentes

- [Consigna del proyecto, v1.0, 03/08/2026; secciones 5, 8 y 9.1](https://drive.google.com/file/d/1QYbozOeRe00IduVfMnNFNlXCkrW4ahbx/view?usp=drivesdk)
- [Planificación académica, v1.0, 31/07/2026; secciones 4.2 y 8](https://drive.google.com/file/d/1a64xOAl1mV5U6p1DtBXCBZ4IrRmuledo/view?usp=drivesdk)
- [Dataset docente y README.txt del archivo original](https://drive.google.com/file/d/19h2aPw2dpY4u6CiOufDs-iy0hOv5RfoT/view?usp=drivesdk)
