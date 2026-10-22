"""Provided smoke tests: they pass once tests/conftest.py has a Delta-enabled ``spark`` fixture."""


def test_spark_runs(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], "id long, name string")
    assert df.count() == 2


def test_delta_round_trip(spark, tmp_path):
    path = str(tmp_path / "smoke")
    spark.createDataFrame([(1, "a")], "id long, name string").write.format("delta").save(path)
    spark.createDataFrame([(2, "b")], "id long, name string").write.format("delta").mode("append").save(path)
    assert spark.read.format("delta").load(path).count() == 2
