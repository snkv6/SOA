import logging
import os
from datetime import timezone

from redis.asyncio.sentinel import Sentinel

REDIS_SENTINELS = os.environ.get("REDIS_SENTINELS", "localhost:26379")
REDIS_MASTER_NAME = os.environ.get("REDIS_MASTER_NAME", "mymaster")
CACHE_TTL_SECONDS = int(os.environ.get("CACHE_TTL_SECONDS", "300"))

logger = logging.getLogger("cache")

sentinels = [(s.split(":")[0], int(s.split(":")[1])) for s in REDIS_SENTINELS.split(",")]
redis = Sentinel(sentinels).master_for(REDIS_MASTER_NAME)


def flight_key(flight_id):
    return f"flight:{flight_id}"


def search_key(origin, destination, date):
    return f"search:{origin}:{destination}:{date or 'any'}"


async def get(key):
    value = await redis.get(key)
    if value is None:
        logger.info("cache miss: %s", key)
    else:
        logger.info("cache hit: %s", key)
    return value


async def put(key, value):
    await redis.set(key, value, ex=CACHE_TTL_SECONDS)


async def invalidate_flight(flight):
    date = flight.departure_time.astimezone(timezone.utc).date()
    keys = [
        flight_key(flight.id),
        search_key(flight.origin, flight.destination, date),
        search_key(flight.origin, flight.destination, None),
    ]
    await redis.delete(*keys)
    logger.info("cache invalidated: %s", keys)
