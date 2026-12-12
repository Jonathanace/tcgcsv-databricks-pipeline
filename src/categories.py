from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from client import session, BASE_URL

CATEGORIES_SCHEMA = """
    categoryId INT NOT NULL,
    name STRING NOT NULL,
    modifiedOn STRING NOT NULL,
    displayName STRING NOT NULL,
    seoCategoryName STRING NOT NULL,
    categoryDescription STRING,
    categoryPageTitle STRING,
    sealedLabel STRING,
    nonSealedLabel STRING,
    conditionGuideUrl STRING,
    isScannable BOOLEAN NOT NULL,
    popularity INT NOT NULL,
    isDirect BOOLEAN NOT NULL
"""


@dp.materialized_view(
    name="tcgcsv.bronze.categories",
    comment="TCGplayer categories",
    schema=CATEGORIES_SCHEMA,
)
def categories_bronze():
    spark = SparkSession.builder.getOrCreate()
    resp = session.get(
        f"{BASE_URL}/categories",
        timeout=120,
    )
    resp.raise_for_status()
    categories = resp.json()["results"]
    return spark.createDataFrame(categories, schema=CATEGORIES_SCHEMA)
