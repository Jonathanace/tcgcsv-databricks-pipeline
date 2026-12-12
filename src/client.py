import requests

session = requests.Session()
session.headers.update(
    {"User-Agent": "tcgcsv-databricks-pipeline/0.0.0 (+https://github.com/Jonathanace/tcgcsv-databricks-pipeline)"}
)

BASE_URL = "https://tcgcsv.com/tcgplayer"