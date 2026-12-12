from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from client import session, BASE_URL
import time

GROUPS_SCHEMA = """
groupId INT NOT NULL,
name STRING NOT NULL,
abbreviation STRING,
isSupplemental BOOLEAN,
publishedOn STRING,
modifiedOn STRING,
categoryId INT NOT NULL
"""


@dp.materialized_view(
    name="groups",
    comment="TCGplayer uses groups to represent collections of products within a category. Each group \
    roughly translates to a set in a card game.",
    schema=GROUPS_SCHEMA,
)
def groups_bronze():
    spark = SparkSession.builder.getOrCreate()
    category_ids = [row.categoryId for row in spark.read.table("categories").select("categoryId").collect()]

    groups = []
    for idx, category_id in enumerate(category_ids):
        if idx > 0:
            time.sleep(0.1)
        url = f"{BASE_URL}/{category_id}/groups"
        resp = session.get(url, timeout=120)
        if resp.status_code == 404:
            continue
        resp.raise_for_status()
        result = resp.json()["results"]
        groups.extend(result)
    return spark.createDataFrame(groups, schema=GROUPS_SCHEMA)
