"""
Message queue implementation with Redis primary and in-memory fallback.
Uses Redis Streams for ordered, persistent message delivery with consumer groups.
Falls back to in-memory queues when Redis is unavailable.
"""

import asyncio
import json
import logging
import time
from collections import defaultdict
from typing import AsyncGenerator, Callable, Optional

import redis.asyncio as redis

from backend.config import Config
from backend.messaging.message_types import TaskMessage, StreamEvent

logger = logging.getLogger(__name__)


class InMemoryFallbackQueue:
    """
    In-memory message queue fallback when Redis is unavailable.
    Provides the same interface as the Redis queue for seamless degradation.
    """

    def __init__(self):
        self._task_messages: list[TaskMessage] = []
        self._result_messages: list[TaskMessage] = []
        self._task_state: dict[str, dict] = {}
        self._consumed_tasks: set[str] = set()
        self._consumed_results: set[str] = set()

    async def publish_task(self, message: TaskMessage) -> str:
        self._task_messages.append(message)
        entry_id = f"mem-{len(self._task_messages)}"
        logger.debug(f"[InMemory] Published task: {message.message_id}")
        return entry_id

    async def publish_result(self, message: TaskMessage) -> str:
        self._result_messages.append(message)
        entry_id = f"mem-{len(self._result_messages)}"
        logger.debug(f"[InMemory] Published result: {message.message_id}")
        return entry_id

    async def consume_tasks(self, consumer_name, count=1, block_ms=2000):
        results = []
        for msg in self._task_messages:
            if msg.message_id not in self._consumed_tasks:
                self._consumed_tasks.add(msg.message_id)
                results.append((f"mem-{msg.message_id}", msg))
                if len(results) >= count:
                    break
        return results

    async def consume_results(self, consumer_name, count=10, block_ms=1000):
        results = []
        for msg in self._result_messages:
            if msg.message_id not in self._consumed_results:
                self._consumed_results.add(msg.message_id)
                results.append((f"mem-{msg.message_id}", msg))
                if len(results) >= count:
                    break
        return results

    async def acknowledge(self, stream, entry_id):
        pass  # No-op for in-memory

    async def publish_stream_event(self, event):
        pass  # No-op; SSE is handled directly by the orchestrator

    async def store_task_state(self, task_id, state):
        self._task_state[task_id] = state

    async def get_task_state(self, task_id):
        return self._task_state.get(task_id)

    async def cleanup_task(self, task_id):
        self._task_state.pop(task_id, None)


class RedisMessageQueue:
    """
    Redis-based message queue using Streams and Pub/Sub.
    
    - Streams: Used for task/step assignment and results (durable, ordered).
    - Pub/Sub: Used for real-time SSE streaming to frontend.
    - Falls back to InMemoryFallbackQueue when Redis is unavailable.
    """

    # Stream names
    TASK_STREAM = "agentic:tasks"
    RESULT_STREAM = "agentic:results"
    STATUS_CHANNEL = "agentic:status"

    def __init__(self):
        self._redis: Optional[redis.Redis] = None
        self._pubsub: Optional[redis.client.PubSub] = None
        self._connected = False
        self._fallback = InMemoryFallbackQueue()
        self._using_fallback = False

    async def connect(self):
        """Establish connection to Redis. Falls back to in-memory if unavailable."""
        if self._connected:
            return

        try:
            self._redis = redis.Redis(
                host=Config.REDIS_HOST,
                port=Config.REDIS_PORT,
                db=Config.REDIS_DB,
                password=Config.REDIS_PASSWORD or None,
                decode_responses=True,
                socket_connect_timeout=3,
                retry_on_timeout=True,
            )
            # Test the connection
            await self._redis.ping()
            self._connected = True
            self._using_fallback = False
            logger.info(f"Connected to Redis at {Config.REDIS_HOST}:{Config.REDIS_PORT}")

            # Create consumer groups if they don't exist
            await self._ensure_consumer_groups()

        except Exception as e:
            logger.warning(f"Redis unavailable ({e}). Using in-memory fallback queue.")
            self._connected = False
            self._using_fallback = True

    async def _ensure_consumer_groups(self):
        """Create consumer groups for streams if they don't exist."""
        streams = [self.TASK_STREAM, self.RESULT_STREAM]
        for stream in streams:
            try:
                await self._redis.xgroup_create(
                    stream, "agents", id="0", mkstream=True
                )
                logger.info(f"Created consumer group 'agents' for stream '{stream}'")
            except redis.ResponseError as e:
                if "BUSYGROUP" in str(e):
                    pass  # Group already exists
                else:
                    raise

    async def disconnect(self):
        """Close Redis connection."""
        if self._redis and self._connected:
            await self._redis.aclose()
            self._connected = False
            logger.info("Disconnected from Redis")

    async def publish_task(self, message: TaskMessage) -> str:
        """Publish a task message to the task stream."""
        if self._using_fallback:
            return await self._fallback.publish_task(message)

        if not self._connected:
            await self.connect()
            if self._using_fallback:
                return await self._fallback.publish_task(message)

        try:
            entry_id = await self._redis.xadd(
                self.TASK_STREAM,
                message.to_redis_dict(),
            )
            logger.debug(f"Published task message {message.message_id} -> {entry_id}")
            return entry_id
        except Exception as e:
            logger.warning(f"Redis publish failed, using fallback: {e}")
            return await self._fallback.publish_task(message)

    async def publish_result(self, message: TaskMessage) -> str:
        """Publish a result message to the result stream."""
        if self._using_fallback:
            return await self._fallback.publish_result(message)

        if not self._connected:
            await self.connect()
            if self._using_fallback:
                return await self._fallback.publish_result(message)

        try:
            entry_id = await self._redis.xadd(
                self.RESULT_STREAM,
                message.to_redis_dict(),
            )
            logger.debug(f"Published result message {message.message_id} -> {entry_id}")
            return entry_id
        except Exception as e:
            logger.warning(f"Redis publish failed, using fallback: {e}")
            return await self._fallback.publish_result(message)

    async def consume_tasks(
        self, consumer_name: str, count: int = 1, block_ms: int = 2000
    ) -> list[tuple[str, TaskMessage]]:
        """Consume task messages from the task stream."""
        if self._using_fallback:
            return await self._fallback.consume_tasks(consumer_name, count, block_ms)

        if not self._connected:
            await self.connect()

        results = []
        try:
            entries = await self._redis.xreadgroup(
                groupname="agents",
                consumername=consumer_name,
                streams={self.TASK_STREAM: ">"},
                count=count,
                block=block_ms,
            )
            if entries:
                for stream_name, messages in entries:
                    for entry_id, data in messages:
                        msg = TaskMessage.from_redis_dict(data)
                        results.append((entry_id, msg))
        except Exception as e:
            logger.error(f"Error consuming tasks: {e}")

        return results

    async def consume_results(
        self, consumer_name: str, count: int = 10, block_ms: int = 1000
    ) -> list[tuple[str, TaskMessage]]:
        """Consume result messages from the result stream."""
        if self._using_fallback:
            return await self._fallback.consume_results(consumer_name, count, block_ms)

        if not self._connected:
            await self.connect()

        results = []
        try:
            entries = await self._redis.xreadgroup(
                groupname="agents",
                consumername=consumer_name,
                streams={self.RESULT_STREAM: ">"},
                count=count,
                block=block_ms,
            )
            if entries:
                for stream_name, messages in entries:
                    for entry_id, data in messages:
                        msg = TaskMessage.from_redis_dict(data)
                        results.append((entry_id, msg))
        except Exception as e:
            logger.error(f"Error consuming results: {e}")

        return results

    async def acknowledge(self, stream: str, entry_id: str):
        """Acknowledge a message as processed."""
        if self._using_fallback:
            return
        if not self._connected:
            return
        try:
            await self._redis.xack(stream, "agents", entry_id)
        except Exception:
            pass

    async def publish_stream_event(self, event: StreamEvent):
        """Publish a real-time streaming event via Pub/Sub."""
        if self._using_fallback:
            return

        if not self._connected:
            return

        try:
            channel = f"{self.STATUS_CHANNEL}:{event.task_id}"
            await self._redis.publish(channel, event.to_sse())
            logger.debug(f"Published stream event: {event.event_type} for task {event.task_id}")
        except Exception as e:
            logger.debug(f"Stream event publish skipped: {e}")

    async def subscribe_events(self, task_id: str) -> AsyncGenerator[StreamEvent, None]:
        """Subscribe to real-time events for a specific task."""
        if self._using_fallback or not self._connected:
            return

        pubsub = self._redis.pubsub()
        channel = f"{self.STATUS_CHANNEL}:{task_id}"

        try:
            await pubsub.subscribe(channel)
            logger.info(f"Subscribed to events for task {task_id}")

            while True:
                message = await pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=1.0
                )
                if message and message["type"] == "message":
                    raw_data = message["data"]
                    yield raw_data
                else:
                    await asyncio.sleep(0.1)

        except asyncio.CancelledError:
            logger.info(f"Event subscription cancelled for task {task_id}")
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    async def store_task_state(self, task_id: str, state: dict):
        """Store task state."""
        if self._using_fallback:
            return await self._fallback.store_task_state(task_id, state)

        if not self._connected:
            return await self._fallback.store_task_state(task_id, state)

        try:
            key = f"agentic:task_state:{task_id}"
            await self._redis.set(key, json.dumps(state), ex=3600)
        except Exception as e:
            logger.debug(f"State storage fallback: {e}")
            await self._fallback.store_task_state(task_id, state)

    async def get_task_state(self, task_id: str) -> Optional[dict]:
        """Retrieve task state."""
        if self._using_fallback:
            return await self._fallback.get_task_state(task_id)

        if not self._connected:
            return await self._fallback.get_task_state(task_id)

        try:
            key = f"agentic:task_state:{task_id}"
            data = await self._redis.get(key)
            if data:
                return json.loads(data)
        except Exception:
            pass

        return await self._fallback.get_task_state(task_id)

    async def cleanup_task(self, task_id: str):
        """Clean up all data associated with a task."""
        if self._using_fallback:
            return await self._fallback.cleanup_task(task_id)

        try:
            if self._connected:
                key = f"agentic:task_state:{task_id}"
                await self._redis.delete(key)
        except Exception:
            pass
        await self._fallback.cleanup_task(task_id)


# Singleton instance
message_queue = RedisMessageQueue()
