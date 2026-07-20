import json
import redis

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

CACHE_TTL_SECONDS = 60


def get_cached_revenue(region: str):
    key = f"revenue:{region}"
    cached = r.get(key)
    if cached:
        return json.loads(cached), True   # (data, is_cache_hit)
    return None, False


def set_cached_revenue(region: str, data: dict):
    key = f"revenue:{region}"
    r.setex(key, CACHE_TTL_SECONDS, json.dumps(data))