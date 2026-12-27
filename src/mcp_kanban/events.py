"""Event Pub/Sub broadcaster with bounded per-subscriber asyncio queues."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager

from mcp_kanban.models import Event

DEFAULT_QUEUE_SIZE = 256


class EventBroadcaster:
    """In-memory fan-out broadcaster using bounded per-subscriber queues."""

    def __init__(self, max_queue_size: int = DEFAULT_QUEUE_SIZE) -> None:
        if max_queue_size < 1:
            raise ValueError("max_queue_size must be >= 1")
        self._max_queue_size = max_queue_size
        self._subscribers: set[asyncio.Queue[Event]] = set()

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    @asynccontextmanager
    async def subscription(self) -> AsyncIterator[asyncio.Queue[Event]]:
        """Register a bounded queue for the lifetime of an async context."""
        queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=self._max_queue_size)
        self._subscribers.add(queue)
        try:
            yield queue
        finally:
            self._subscribers.discard(queue)

    async def subscribe(self) -> AsyncIterator[Event]:
        """Async generator yielding published events for a single subscriber."""
        async with self.subscription() as queue:
            while True:
                yield await queue.get()

    def publish(self, event: Event) -> None:
        """Broadcast an event to all subscribers without blocking.

        When a subscriber queue is full, drops its oldest item to retain
        the newest event without stalling the publisher or other subscribers.
        """
        for queue in list(self._subscribers):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:
                    pass

    def publish_many(self, events: Iterable[Event]) -> None:
        """Broadcast multiple events in order."""
        for event in events:
            self.publish(event)
