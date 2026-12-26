import logging

from nats.js import api

from . import common as nats_helpers


async def publish_messages(cluster_inst, stream, subject, messages=(), bytes=None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    for message in messages:
        payload = message.encode() if isinstance(message, str) else message
        await nc.jetstream().publish(subject, payload, stream=stream)
    if bytes is not None:
        await nc.jetstream().publish(subject, bytes, stream=stream)
    await nc.flush()
    logging.debug("Finished publishing to " + subject)

    await nc.close()


async def add_stream(cluster_inst, stream_name, stream_subjects, **config):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    stream_info = await js.add_stream(name=stream_name, subjects=stream_subjects, **config)
    logging.debug("added NATS jet stream: " + str(stream_info))

    await nc.close()


async def get_stream_info(cluster_inst, stream_name) -> api.StreamInfo:
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    stream_info = await js.stream_info(stream_name)
    logging.debug("recived NATS jet stream info: " + str(stream_info))

    await nc.close()
    return stream_info


async def delete_stream(cluster_inst, stream_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    # Persist messages on 'foo's subject.
    await js.delete_stream(name=stream_name)

    await nc.close()


async def add_durable_consumer(cluster_inst, stream_name, consumer_name, ack_wait_sec = None):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    consumer_config = api.ConsumerConfig(name=consumer_name, durable_name=consumer_name)
    if ack_wait_sec is not None:
        consumer_config.ack_wait = ack_wait_sec

    # Persist messages on 'foo's subject.
    consumer_info = await js.add_consumer(stream=stream_name, config=consumer_config)
    logging.debug("added durable NATS jet stream consumer: " + str(consumer_info))

    await nc.close()


async def get_consumer_info(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    consumer_info = await nc.jetstream().consumer_info(stream_name, consumer_name)
    await nc.close()
    return consumer_info


async def delete_durable_consumer(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    logging.debug("NATS connection status: " + str(nc.is_connected))

    # Create JetStream context.
    js = nc.jetstream()

    # Persist messages on 'foo's subject.
    await js.delete_consumer(stream_name, consumer_name)

    await nc.close()


async def get_num_ack_pending(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.num_ack_pending


async def get_delivered_consumer_seq(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.delivered.consumer_seq


async def get_num_waiting(cluster_inst, stream_name, consumer_name):
    nc = await nats_helpers.nats_connect_ssl(cluster_inst)
    js = nc.jetstream()

    consumer_info = await js.consumer_info(stream_name, consumer_name)

    await nc.close()
    return consumer_info.num_waiting
