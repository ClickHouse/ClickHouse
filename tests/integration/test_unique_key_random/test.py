"""Random concurrent INSERTs, DELETEs and reads of UNIQUE KEY tables, with merges, DETACH / ATTACH and `kill -9`.

A failure prints the broken rule and the operations on its key, and saves the histories. A seed doesn't fix the run, as
some choices depend on earlier answers: check a saved history again with `checker.py`.

| Variable                    | Default | Meaning                                                               |
|-----------------------------|---------|-----------------------------------------------------------------------|
| `UNIQUE_KEY_RANDOM_SEED`    | 0       | `random` draws one (printed)                                          |
| `UNIQUE_KEY_RANDOM_SECONDS` | 30      | load per layout                                                       |
| `UNIQUE_KEY_RANDOM_ROUNDS`  |         | this many random layouts, with seeds from SEED on, not the fixed ones |
| `UNIQUE_KEY_RANDOM_SET`     |         | `axis=value+value:...` pins axes of `workload.py`                     |
"""

import logging
import os
import random

import pytest

from helpers.cluster import ClickHouseCluster

from .checker import activity, check, explain
from .workload import LAYOUTS, OPERATION_AXES, RESTART_SECONDS, Server, Table, choose_axes, draw_layout

ROUNDS = int(os.environ.get("UNIQUE_KEY_RANDOM_ROUNDS", 0))

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=["configs/logger.xml"],
    stay_alive=True,
    with_zookeeper=True,
    # Transactions, and so UNIQUE KEY, need these.
    keeper_required_feature_flags=[
        "filtered_list",
        "multi_read",
        "list_with_stat_and_data",
        "check_stat",
        "create_if_not_exists",
        "try_remove",
    ],
)

# With fewer of these in its history, see `activity`, a table was tested too little.
MINIMUMS = {
    "overwrite": {"overlapping": 3, "conflict": 10},
    "ignore": {"overlapping": 3, "conflict": 10},
    "abort": {"overlapping": 3, "rejected": 10, "reused": 10},
}


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def first_seed():
    seed = os.environ.get("UNIQUE_KEY_RANDOM_SEED", "0")
    return random.SystemRandom().randrange(10**9) if seed == "random" else int(seed)


@pytest.mark.parametrize("layout", range(ROUNDS) or LAYOUTS)
def test_random(started_cluster, first_seed, layout):
    seed = first_seed + layout if ROUNDS else first_seed
    seconds = float(os.environ.get("UNIQUE_KEY_RANDOM_SECONDS", 30))
    pins = os.environ.get("UNIQUE_KEY_RANDOM_SET", "")
    pinned = dict(pair.split("=") for pair in pins.split(":") if pair)
    rerun = (
        f"UNIQUE_KEY_RANDOM_SEED={seed} UNIQUE_KEY_RANDOM_ROUNDS={min(ROUNDS, 1)} UNIQUE_KEY_RANDOM_SECONDS={seconds:g}"
        + (f" UNIQUE_KEY_RANDOM_SET={pins}" if pins else "")
    )

    axes = choose_axes(draw_layout(seed, pinned) if ROUNDS else LAYOUTS[layout], pinned)
    logging.info("%s: %s", rerun, axes)
    if node.get_process_pid("clickhouse") is None:  # it crashed in an earlier round
        node.start_clickhouse(RESTART_SECONDS)
    server = Server(node)
    tables = [
        Table(server, f"uk_{layout}_{action}", {**axes, "conflict_action": [action]}, seed)
        for action in axes["conflict_action"]
    ]
    try:
        for table in tables:
            table.create()
            table.start()
        kills = min(10, max(2, int(seconds / 6))) if "repeated_kill" in axes["fault"] else axes["fault"].count("kill")
        pause = seconds / (kills + 1)
        for _ in range(kills):
            if server.stop.wait(pause):
                break
            server.kill()
            for table in tables:
                table.used.update([("fault", "kill"), ("fault", "repeated_kill")])
        server.stop.wait(pause)
        server.join()
        if not server.errors:
            server.wait_until_quiet()
            for table in tables:
                table.history.settle(server.quiet_times)
                server.start(table.checkpoint)
    finally:
        server.join()
        for table in tables:
            table.resenders.shutdown()

    problems, unproven = server.errors[:3], []  # after a crash every thread has one
    for table in tables:
        table.history.events += server.kills
        counts = activity(table.history)
        logging.info("%s: %s", table.name, dict(counts))
        if violations := check(table.history):
            problems.append(f"{table.name}: {explain(table.history, violations)}")
        for name, minimum in MINIMUMS[table.history.conflict_action].items():
            if counts[name] < minimum and not pinned:  # a pin can put them out of reach
                unproven.append(f"{table.name}: only {counts[name]} {name}, the minimum is {minimum}")
        unused = {(axis, value) for axis in OPERATION_AXES for value in table.axes[axis]} - set(table.used)
        if unused:
            unproven.append(f"{table.name}: never succeeded: {unused}")
    if not (problems or unproven):
        return
    for table in tables:
        table.history.save(os.path.join(cluster.instances_dir, f"history_{table.name}_{seed}.json"))
    # A run that stopped early has tested too little anyway.
    pytest.fail("\n".join([f"{rerun}, histories in {cluster.instances_dir}"] + (problems or unproven)))
