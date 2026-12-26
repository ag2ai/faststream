from importlib.metadata import version

_REDIS_VERSION = version("redis")

major, minor, patch, *_ = _REDIS_VERSION.split(".")

_REDIS_MAJOR, _REDIS_MINOR = int(major), int(minor)

# The async cluster client gained `driver_info` later than standalone Redis.
REDIS_V800 = _REDIS_MAJOR >= 8
REDIS_V720 = (_REDIS_MAJOR, _REDIS_MINOR) >= (7, 2)

# `xreadgroup(claim_min_idle_time=...)` appeared in redis-py 7.1.0
REDIS_V710 = (_REDIS_MAJOR, _REDIS_MINOR) >= (7, 1)
