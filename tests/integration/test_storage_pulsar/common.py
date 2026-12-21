def pulsar_table(
    name, topic, group, extra_settings="", service_url="pulsar://pulsar1:6650"
):
    return f"""
        CREATE TABLE {name} (key UInt64, value UInt64)
        ENGINE = Pulsar
        SETTINGS pulsar_service_url = '{service_url}',
                 pulsar_topic_list = '{topic}',
                 pulsar_group_name = '{group}',
                 pulsar_format = 'JSONEachRow'{extra_settings}
    """


# The send timeout of a producer is the poll timeout of its table, 500 ms by default, which a
# busy broker can exceed. A table that is only written to gets the 30 s default of the client.
WRITER_SETTINGS = ", pulsar_poll_timeout_ms = 30000"
