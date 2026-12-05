import pytest
from conftest import Cluster

from dfs.messages import AppendEntries, AppendEntriesResponse
from dfs.raft import RaftNode
from dfs.sim.clock import SimClock


def _replay_after(clock: SimClock, node: RaftNode, message: object, delay: int) -> list[object]:
    replayed: list[object] = []

    def replay() -> None:
        replayed.append(message)
        node.receive(message)

    clock.schedule(delay, replay)
    clock.advance(delay)
    return replayed


def _replicated_cluster(
    seed: int, size: int = 3
) -> tuple[Cluster, RaftNode, list[tuple[str, object]]]:
    cluster = Cluster(seed, size)
    cluster.run(ticks=200)
    leader = cluster.leader()
    delivered: list[tuple[str, object]] = []

    def record(recipient: str, message: object) -> None:
        delivered.append((recipient, message))

    cluster.simulation.network.subscribe(record)
    for step in range(3):
        cluster.submit(f"create /f{step}".encode())
        cluster.run(ticks=60)
    return cluster, leader, delivered


def test_a_duplicated_append_does_not_truncate() -> None:
    cluster, leader, delivered = _replicated_cluster(seed=1)
    duplicate: tuple[str, AppendEntries] | None = None
    for recipient, message in delivered:
        if (
            recipient != leader.node_id
            and isinstance(message, AppendEntries)
            and message.prev_log_index == 1
            and tuple(entry.index for entry in message.entries) == (2,)
        ):
            duplicate = (recipient, message)
            break
    assert duplicate is not None
    follower, stale = duplicate
    node = cluster.nodes[follower]
    log_before = node.log
    commit_before = node.commit_index

    replayed = _replay_after(cluster.simulation.clock, node, stale, 10)

    assert replayed == [stale]
    assert node.log == log_before == leader.log
    assert node.commit_index == commit_before == 3

    cluster.run(ticks=20)
    assert node.log == leader.log
    assert leader.match_index[follower] == 3
    assert leader.next_index[follower] == 4


def test_a_stale_response_does_not_regress_match_index() -> None:
    cluster, leader, delivered = _replicated_cluster(seed=1)
    stale: AppendEntriesResponse | None = None
    for recipient, message in delivered:
        if (
            recipient == leader.node_id
            and isinstance(message, AppendEntriesResponse)
            and message.success
            and message.voter_id != leader.node_id
            and message.acknowledged_index == 2
        ):
            stale = message
            break
    assert stale is not None
    peer = stale.voter_id
    assert leader.match_index[peer] == 3
    assert leader.next_index[peer] == 4
    commit_before = leader.commit_index

    replayed = _replay_after(cluster.simulation.clock, leader, stale, 10)

    assert replayed == [stale]
    assert leader.match_index[peer] == 3
    assert leader.next_index[peer] == 4
    assert leader.commit_index == commit_before == 3


def test_a_reordered_batch_ends_log_matching(monkeypatch: pytest.MonkeyPatch) -> None:
    cluster = Cluster(seed=1, size=2)
    cluster.run(ticks=200)
    leader = cluster.leader()
    follower = next(name for name in cluster.names if name != leader.node_id)
    network = cluster.simulation.network
    original_send = network.send
    held: list[AppendEntries] = []

    def hold_replication(sender: str, recipient: str, message: object) -> None:
        if (
            sender == leader.node_id
            and recipient == follower
            and isinstance(message, AppendEntries)
            and message.entries
        ):
            held.append(message)
            return
        original_send(sender, recipient, message)

    monkeypatch.setattr(network, "send", hold_replication)
    for step in range(3):
        cluster.submit(f"create /f{step}".encode())
    monkeypatch.setattr(network, "send", original_send)

    assert [tuple(entry.index for entry in message.entries) for message in held] == [
        (1,),
        (1, 2),
        (1, 2, 3),
    ]

    for message in reversed(held):
        cluster.nodes[follower].receive(message)

    node = cluster.nodes[follower]
    assert node.log == leader.log
    cluster.run(ticks=200)

    assert node.log == leader.log
    assert [entry.command for entry in node.log] == [
        b"create /f0",
        b"create /f1",
        b"create /f2",
    ]
    assert leader.match_index[follower] == 3
    assert leader.next_index[follower] == 4
    assert node.commit_index == 3
    assert leader.commit_index == 3
