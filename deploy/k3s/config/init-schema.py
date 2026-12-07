"""Idempotent MongoDB schema initialization for the three project databases."""

import os

from database import MongoDB

with MongoDB() as serving:
    serving.initialize()
with MongoDB(database=os.environ["MONGO_COLLECTOR_DATABASE"]) as collector:
    collector.initialize()
with MongoDB(database=os.environ["QUALITY_MONGO_DATABASE"]) as quality:
    quality.initialize_quality()
print("schemas ready")
