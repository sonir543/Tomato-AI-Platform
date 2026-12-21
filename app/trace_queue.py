import asyncio
import json
import logging
import time
import uuid


logger = logging.getLogger("tomato")


class RedisTraceQueue:
    def __init__(
        self,
        redis,
        maxsize=10000,
        stream="tomato:trace-jobs",
        group="tomato-trace-workers",
        on_drop=None,
        worker_redis=None,
        block_ms=5000,
        claim_interval_seconds=60,
    ):
        self.redis = redis
        self.worker_redis = worker_redis or redis
        self._owns_worker_redis = worker_redis is not None and worker_redis is not redis
        self.block_ms = max(100, int(block_ms))
        self.claim_interval_seconds = max(1.0, float(claim_interval_seconds))
        self.maxsize = maxsize
        self.stream = stream
        self.group = group
        self.consumer = "worker-" + uuid.uuid4().hex
        self.depth = 0
        self._producers = set()
        self.on_drop = on_drop
        self._last_claim_at = 0.0

    async def initialize(self):
        try:
            await self.redis.xgroup_create(self.stream, self.group, id="0", mkstream=True)
        except Exception as error:
            if "BUSYGROUP" not in str(error):
                raise
        self.depth = await self.redis.xlen(self.stream)

    def put_nowait(self, item):
        task = asyncio.create_task(self._enqueue(item))
        self._producers.add(task)
        task.add_done_callback(self._producers.discard)
        task.add_done_callback(self._report_producer_error)

    async def _enqueue(self, item):
        await self.redis.xadd(
            self.stream,
            {"payload": json.dumps(item, separators=(",", ":"))},
            maxlen=self.maxsize,
            approximate=True,
        )
        self.depth += 1

    def _report_producer_error(self, task):
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error(
                "Could not enqueue asynchronous gateway record",
                exc_info=(type(error), error, error.__traceback__),
            )
            if self.on_drop:
                self.on_drop()

    def qsize(self):
        return max(0, self.depth)

    async def run(self, dispatch):
        while True:
            try:
                entries = []
                now = time.monotonic()
                if now - self._last_claim_at >= self.claim_interval_seconds:
                    claimed = await self.worker_redis.xautoclaim(
                        self.stream,
                        self.group,
                        self.consumer,
                        min_idle_time=30000,
                        start_id="0-0",
                        count=32,
                    )
                    entries = claimed[1]
                    self._last_claim_at = now
                if not entries:
                    batches = await self.worker_redis.xreadgroup(
                        self.group,
                        self.consumer,
                        {self.stream: ">"},
                        count=32,
                        block=self.block_ms,
                    )
                    entries = batches[0][1] if batches else []
                for entry_id, fields in entries:
                    try:
                        item = json.loads(fields["payload"])
                        await asyncio.to_thread(dispatch, item)
                    except Exception:
                        logger.exception("Could not persist asynchronous gateway record")
                        continue
                    await self.worker_redis.xack(self.stream, self.group, entry_id)
                    await self.worker_redis.xdel(self.stream, entry_id)
                    self.depth = max(0, self.depth - 1)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Redis trace worker failed; retrying")
                await asyncio.sleep(2)

    async def close(self):
        if self._owns_worker_redis:
            await self.worker_redis.aclose()

    async def drain(self, timeout=5):
        if self._producers:
            await asyncio.gather(*tuple(self._producers), return_exceptions=True)
        deadline = asyncio.get_running_loop().time() + timeout
        while self.depth and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.05)
