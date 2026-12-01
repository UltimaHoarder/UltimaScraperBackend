"""Shared durable job materialization, leases and reliable queue recovery.

Historical MPS keys and legacy plan versions remain wire-compatible.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

from redis.exceptions import WatchError

from ..redis_channels import KEY_PREFIX

logger = logging.getLogger(__name__)

MPS_MATERIALIZATION_BATCH_SIZE = 1000
MPS_MATERIALIZATION_PLAN_VERSION = 2
MPS_MATERIALIZATION_PLAN_TTL_SECONDS = 7 * 24 * 60 * 60
MPS_MATERIALIZATION_LOCK_TTL_SECONDS = 90
MPS_MATERIALIZATION_QUEUE_KEY = f"{KEY_PREFIX}:mps:materialization:queue"
MPS_MATERIALIZATION_PROCESSING_KEY = f"{KEY_PREFIX}:mps:materialization:processing"
MPS_MATERIALIZATION_PLAN_KEY = f"{KEY_PREFIX}:mps:materialization:{{job_id}}"
MPS_MATERIALIZATION_LOCK_KEY = f"{KEY_PREFIX}:mps:materialization:{{job_id}}:lock"


class MPSMaterializationLockLost(RuntimeError):
    """The current owner lost its lock before another owner appeared."""


def decode_redis_value(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode()
    return str(value)


def mps_materialization_lock_key(job_id: str) -> str:
    return MPS_MATERIALIZATION_LOCK_KEY.format(job_id=job_id)


async def refresh_mps_materialization_lock(
    client: Any,
    *,
    lock_key: str,
    owner: str,
) -> None:
    compare_and_expire = """
    if redis.call('get', KEYS[1]) == ARGV[1] then
        return redis.call('expire', KEYS[1], ARGV[2])
    end
    return 0
    """
    while True:
        await asyncio.sleep(MPS_MATERIALIZATION_LOCK_TTL_SECONDS / 3)
        try:
            refreshed = await client.eval(compare_and_expire, 1, lock_key, owner,
                                           MPS_MATERIALIZATION_LOCK_TTL_SECONDS)
            if not refreshed:
                return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning('Could not refresh MPS materialization lock %s', lock_key, exc_info=True)


async def release_mps_materialization_lock(
    client: Any,
    *,
    lock_key: str,
    owner: str,
) -> None:
    compare_and_delete = """
    if redis.call('get', KEYS[1]) == ARGV[1] then
        return redis.call('del', KEYS[1])
    end
    return 0
    """
    try:
        await client.eval(compare_and_delete, 1, lock_key, owner)
        return
    except Exception:
        # Lightweight Redis implementations may not support Lua. Preserve the
        # same atomic ownership check with WATCH/MULTI instead.
        logger.debug("Ignoring a failure in release_mps_materialization_lock", exc_info=True)

    while True:
        pipe = client.pipeline(transaction=True)
        try:
            await pipe.watch(lock_key)
            current_owner = await pipe.get(lock_key)
            if current_owner is None or decode_redis_value(current_owner) != owner:
                return
            pipe.multi()
            pipe.delete(lock_key)
            await pipe.execute()
            return
        except WatchError:
            continue
        finally:
            await pipe.reset()

