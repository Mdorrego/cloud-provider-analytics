# Snapshots Parquet de la ejecución

Copias byte a byte de todos los Parquet comprometidos del Data Lake. Se excluye _spark_metadata, porque las rutas del sink de streaming corresponden al entorno original. Estos son snapshots batch portables para revisión. El pipeline crea su propio run/ y sus propios checkpoints. No se modificaron los datos ni los tipos de los archivos.
