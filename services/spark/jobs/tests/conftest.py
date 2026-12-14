import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# den Ordner jobs/ importierbar machen (dort liegt regeln.py)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(scope="session")
def spark():
    sitzung = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield sitzung
    sitzung.stop()