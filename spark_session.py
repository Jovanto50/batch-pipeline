import os
import sys
from pyspark.sql import SparkSession


class SparkManager:
    """Creates and holds one SparkSession with the Windows fixes baked in."""

    def __init__(self, app_name="batch_pipeline", master="local[*]"):
        self.app_name = app_name
        self.master = master
        self._spark = None  # created later, only when first needed

        # Make Spark's worker processes use this conda env's Python
        os.environ["PYSPARK_PYTHON"] = sys.executable
        os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    def get(self):
        """Return the SparkSession, creating it the first time."""
        if self._spark is None:
            self._spark = (
                SparkSession.builder
                .appName(self.app_name)
                .master(self.master)
                # Hostname has an underscore, which Spark rejects
                .config("spark.driver.host", "localhost")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .getOrCreate()
            )
        return self._spark

    def stop(self):
        """Shut Spark down cleanly."""
        if self._spark is not None:
            self._spark.stop()
            self._spark = None

    # These two let you use it in a "with" block, which stops Spark automatically
    def __enter__(self):
        return self.get()

    def __exit__(self, exc_type, exc, tb):
        self.stop()