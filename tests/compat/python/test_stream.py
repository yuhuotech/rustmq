"""Comprehensive RabbitMQ Stream Protocol compatibility tests using official `rstream` SDK."""

from __future__ import annotations

import asyncio

import rstream
from rstream import (
    AMQPMessage,
    Consumer,
    ConsumerOffsetSpecification,
    MessageContext,
    OffsetType,
    Producer,
    Properties,
    RawMessage,
    amqp_decoder,
)

from conftest import CompatConfig, unique


def _make_producer(cfg: CompatConfig) -> Producer:
    return Producer(
        host=cfg.host,
        port=cfg.stream_port,
        vhost=cfg.vhost,
        username=cfg.user,
        password=cfg.password,
        load_balancer_mode=False,
    )


def _make_consumer(cfg: CompatConfig) -> Consumer:
    return Consumer(
        host=cfg.host,
        port=cfg.stream_port,
        vhost=cfg.vhost,
        username=cfg.user,
        password=cfg.password,
        load_balancer_mode=False,
    )


def test_stream_create_publish_and_consume_first(cfg: CompatConfig) -> None:
    stream = unique("rstream.basic")

    async def _run() -> None:
        producer = _make_producer(cfg)
        consumer = _make_consumer(cfg)
        await producer.start()
        await consumer.start()
        try:
            await producer.create_stream(stream, exists_ok=False)
            assert await producer.stream_exists(stream) is True

            for i in range(4):
                await producer.send_wait(stream=stream, message=RawMessage(f"msg-{i}".encode()))

            got: list[tuple[int, bytes]] = []
            done = asyncio.Event()

            async def on_msg(msg: bytes, ctx: MessageContext) -> None:
                got.append((ctx.offset, msg))
                if len(got) >= 4:
                    done.set()

            await consumer.subscribe(
                stream=stream,
                callback=on_msg,
                offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST, None),
            )
            await asyncio.wait_for(done.wait(), timeout=5.0)

            assert [body for _, body in got] == [b"msg-0", b"msg-1", b"msg-2", b"msg-3"]
            offsets = [off for off, _ in got]
            assert offsets == sorted(offsets) and len(set(offsets)) == 4
        finally:
            await consumer.close()
            try:
                await producer.delete_stream(stream, missing_ok=True)
            finally:
                await producer.close()

    asyncio.run(_run())


def test_stream_batch_publish_and_non_destructive_replay(cfg: CompatConfig) -> None:
    stream = unique("rstream.batch")

    async def _run() -> None:
        producer = _make_producer(cfg)
        await producer.start()
        try:
            await producer.create_stream(stream, exists_ok=False)

            confirmed = asyncio.Event()
            confirm_ids: list[int] = []

            async def on_confirm(status: rstream.ConfirmationStatus) -> None:
                assert status.is_confirmed is True
                confirm_ids.append(status.message_id)
                if len(confirm_ids) >= 5:
                    confirmed.set()

            batch = [RawMessage(f"batch-{i}".encode()) for i in range(5)]
            await producer.send_batch(
                stream=stream,
                batch=batch,
                publisher_name=unique("pub"),
                on_publish_confirm=on_confirm,
            )
            await asyncio.wait_for(confirmed.wait(), timeout=5.0)

            async def consume_from_first() -> list[bytes]:
                consumer = _make_consumer(cfg)
                await consumer.start()
                got: list[bytes] = []
                done = asyncio.Event()

                async def cb(msg: bytes, _ctx: MessageContext) -> None:
                    got.append(msg)
                    if len(got) >= 5:
                        done.set()

                try:
                    await consumer.subscribe(
                        stream=stream,
                        callback=cb,
                        offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST, None),
                    )
                    await asyncio.wait_for(done.wait(), timeout=5.0)
                    return got
                finally:
                    await consumer.close()

            pass1 = await consume_from_first()
            pass2 = await consume_from_first()
            expected = [f"batch-{i}".encode() for i in range(5)]
            assert pass1 == expected
            assert pass2 == expected
        finally:
            try:
                await producer.delete_stream(stream, missing_ok=True)
            finally:
                await producer.close()

    asyncio.run(_run())


def test_stream_offset_tracking_store_and_query(cfg: CompatConfig) -> None:
    stream = unique("rstream.offset")
    sub_name = unique("rstream.sub")

    async def _run() -> None:
        producer = _make_producer(cfg)
        consumer1 = _make_consumer(cfg)
        consumer2 = _make_consumer(cfg)
        await producer.start()
        await consumer1.start()
        await consumer2.start()
        try:
            await producer.create_stream(stream, exists_ok=False)
            for i in range(5):
                await producer.send_wait(stream=stream, message=RawMessage(f"item-{i}".encode()))

            # Consumer 1 reads first 3 messages and stores offset of item-2.
            seen1: list[tuple[int, bytes]] = []
            got3 = asyncio.Event()

            async def on_msg1(msg: bytes, ctx: MessageContext) -> None:
                seen1.append((ctx.offset, msg))
                if len(seen1) == 3:
                    await consumer1.store_offset(stream=stream, subscriber_name=sub_name, offset=ctx.offset)
                    got3.set()

            await consumer1.subscribe(
                stream=stream,
                callback=on_msg1,
                subscriber_name=sub_name,
                offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST, None),
            )
            await asyncio.wait_for(got3.wait(), timeout=5.0)

            stored_off = await consumer1.query_offset(stream=stream, subscriber_name=sub_name)
            assert stored_off == seen1[2][0]

            # Consumer 2 resumes strictly at stored_off + 1 -> gets ONLY item-3 and item-4.
            seen2: list[bytes] = []
            got_rest = asyncio.Event()

            async def on_msg2(msg: bytes, _ctx: MessageContext) -> None:
                seen2.append(msg)
                if len(seen2) >= 2:
                    got_rest.set()

            await consumer2.subscribe(
                stream=stream,
                callback=on_msg2,
                offset_specification=ConsumerOffsetSpecification(OffsetType.OFFSET, stored_off + 1),
            )
            await asyncio.wait_for(got_rest.wait(), timeout=5.0)
            assert seen2 == [b"item-3", b"item-4"]
        finally:
            await consumer2.close()
            await consumer1.close()
            try:
                await producer.delete_stream(stream, missing_ok=True)
            finally:
                await producer.close()

    asyncio.run(_run())


def test_stream_offset_types_next_and_last(cfg: CompatConfig) -> None:
    stream = unique("rstream.nextlast")

    async def _run() -> None:
        producer = _make_producer(cfg)
        c_next = _make_consumer(cfg)
        c_last = _make_consumer(cfg)
        await producer.start()
        await c_next.start()
        await c_last.start()
        try:
            await producer.create_stream(stream, exists_ok=False)
            await producer.send_wait(stream=stream, message=RawMessage(b"hist-0"))
            await producer.send_wait(stream=stream, message=RawMessage(b"hist-1"))

            # 1. OffsetType.NEXT skips historical messages and delivers ONLY newly published ones.
            next_msgs: list[bytes] = []
            next_done = asyncio.Event()

            async def on_next(msg: bytes, _ctx: MessageContext) -> None:
                next_msgs.append(msg)
                if len(next_msgs) >= 1:
                    next_done.set()

            await c_next.subscribe(
                stream=stream,
                callback=on_next,
                offset_specification=ConsumerOffsetSpecification(OffsetType.NEXT, None),
            )
            await asyncio.sleep(0.1)
            await producer.send_wait(stream=stream, message=RawMessage(b"live-2"))
            await asyncio.wait_for(next_done.wait(), timeout=5.0)
            assert next_msgs == [b"live-2"], f"OffsetType.NEXT received historical messages: {next_msgs}"

            # 2. OffsetType.LAST receives the latest chunk containing live-2.
            last_msgs: list[bytes] = []
            last_done = asyncio.Event()

            async def on_last(msg: bytes, _ctx: MessageContext) -> None:
                last_msgs.append(msg)
                if msg == b"live-2":
                    last_done.set()

            await c_last.subscribe(
                stream=stream,
                callback=on_last,
                offset_specification=ConsumerOffsetSpecification(OffsetType.LAST, None),
            )
            await asyncio.wait_for(last_done.wait(), timeout=5.0)
            assert b"live-2" in last_msgs
        finally:
            await c_last.close()
            await c_next.close()
            try:
                await producer.delete_stream(stream, missing_ok=True)
            finally:
                await producer.close()

    asyncio.run(_run())


def test_stream_amqp_message_properties_and_delete(cfg: CompatConfig) -> None:
    stream = unique("rstream.amqpmsg")

    async def _run() -> None:
        producer = _make_producer(cfg)
        consumer = _make_consumer(cfg)
        await producer.start()
        await consumer.start()
        try:
            await producer.create_stream(stream, exists_ok=False)

            msg = AMQPMessage(
                body=b"structured-stream-event",
                properties=Properties(
                    message_id="st-msg-1",
                    subject="events.order",
                    correlation_id="st-corr-99",
                ),
            )
            await producer.send_wait(stream=stream, message=msg)

            received: list[AMQPMessage] = []
            done = asyncio.Event()

            async def on_msg(decoded: AMQPMessage, _ctx: MessageContext) -> None:
                received.append(decoded)
                done.set()

            await consumer.subscribe(
                stream=stream,
                callback=on_msg,
                decoder=amqp_decoder,
                offset_specification=ConsumerOffsetSpecification(OffsetType.FIRST, None),
            )
            await asyncio.wait_for(done.wait(), timeout=5.0)

            assert len(received) == 1
            rx = received[0]
            assert rx.body == b"structured-stream-event"
            assert rx.properties.message_id == b"st-msg-1"
            assert rx.properties.subject == b"events.order"
            assert rx.properties.correlation_id == b"st-corr-99"

            await consumer.close()
            await producer.delete_stream(stream, missing_ok=False)
            assert await producer.stream_exists(stream) is False
        finally:
            try:
                await consumer.close()
            except Exception:
                pass
            await producer.close()

    asyncio.run(_run())
