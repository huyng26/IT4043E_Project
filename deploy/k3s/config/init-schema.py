"""Idempotent MongoDB schema initialization for the three project databases."""

import os

from database import MongoDB
from database.forecasts import initialize_forecasts
from database.products import initialize_products
from database.speed import initialize_speed

with MongoDB() as serving:
    serving.initialize()
    initialize_products(serving.db, "live")
    initialize_speed(serving.db, "live")
    initialize_forecasts(serving.db, "live")
with MongoDB(database=os.environ["MONGO_COLLECTOR_DATABASE"]) as collector:
    collector.initialize()
with MongoDB(database=os.environ["QUALITY_MONGO_DATABASE"]) as quality:
    quality.initialize_quality()
    initialize_products(quality.db, "experiment")
    initialize_speed(quality.db, "experiment")
    initialize_forecasts(quality.db, "experiment")
print("schemas ready")
