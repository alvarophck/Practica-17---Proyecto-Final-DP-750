# Guía de pruebas (10 minutos)

Todo está ya cargado en tu workspace de Databricks. Esta guía te lleva por lo que puedes comprobar y capturar.

## 1. Mirar los datos: el dashboard
Abre el dashboard publicado **Sala de control - Sistema eléctrico español** (carpeta del proyecto → Dashboards).
Tiene 3 indicadores, demanda y precio diarios, mix de generación, viento frente a producción eólica, días con precio ≤ 0 y balance de intercambios por frontera.

## 2. Repetir una carga y ver que no duplica
En el cuaderno driver (`New Notebook ...`) están las celdas ya ejecutadas:
- **Carga inicial** (enero a marzo 2025) y **segunda carga** (abril 2025, `carga-incremental-4`).
- **Repetición idéntica** (`carga-incremental-5`): todos los ficheros salen `OMITIDO` y el MERGE no inserta ni actualiza nada.
Para repetirlo tú, vuelve a ejecutar esa celda y consulta `quality.ingest_log`.

## 3. Ver fallar la calidad
La celda del fichero malo (`carga-mala-1`) escribe en el volumen un fichero OMIE con fecha 2999, periodo 99 y un precio absurdo.
La puerta de calidad (`06_puerta_calidad`) falla, gold no se actualiza y las filas rechazadas quedan en `quality.rechazos`.
Para dejarlo limpio se borra el fichero del volumen y las filas de silver y bronze (ya hecho).

## 4. Seguridad
Ejecuta `sql/03_seguridad.sql` en el editor SQL: `SHOW GRANTS`, vista restringida, filtro de filas y máscara de columna.
Con tu usuario (administrador) ves todo; con otro usuario sin el grupo `admins` verías solo puntos peninsulares y `*** restringido ***`.

## 5. Optimización y job
- `notebooks/09_optimizacion.py`: mide dos consultas antes y después de `OPTIMIZE` con liquid clustering y guarda los tiempos en `quality.benchmark`.
- Job: crea el job desde `resources/job.yml` (8 tareas) o desde la interfaz de Workflows y lánzalo.

## 6. Capturas
Usa `docs/capturas.md` como lista. No dejes visible ningún correo ni token.
