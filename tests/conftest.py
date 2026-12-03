"""Fixtures compartidos. Los tests de Spark se omiten si pyspark no está instalado."""
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
MUESTRAS = RAIZ / "data" / "sample"
FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    import tempfile

    constructor = (
        SparkSession.builder.master("local[2]")
        .appName("tests-electrico")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp(prefix="warehouse-"))
        .config("spark.sql.sources.default", "delta")  # en Databricks el formato por defecto ya es Delta
    )
    try:  # Delta Lake es opcional: sin él solo se omiten las pruebas de MERGE
        from delta import configure_spark_with_delta_pip

        constructor = configure_spark_with_delta_pip(
            constructor.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    except Exception:
        pass
    sesion = constructor.getOrCreate()
    yield sesion
    sesion.stop()


def leer(ruta: Path) -> str:
    return Path(ruta).read_text(encoding="utf-8")
