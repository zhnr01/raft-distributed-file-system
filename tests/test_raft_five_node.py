from conftest import ELECTION_TIMEOUT_MIN, TICK, Cluster

from dfs.state import Role


def _settle(cluster: Cluster) -> None:
    cluster.run(ticks=200)


def _live_leaders(cluster: Cluster) -> tuple[str, ...]:
    return tuple(name for name in cluster.leaders() if cluster.simulation.is_running(name))


def _leader_other_than(cluster: Cluster, excluded: str) -> str:
    return next(name for name in _live_leaders(cluster) if name != excluded)


def test_a_five_node_cluster_commits_with_a_majority() -> None:
    cluster = Cluster(seed=11, size=5)
    _settle(cluster)
    leader = cluster.leader().node_id
    crashed = next(name for name in cluster.names if name != leader)

    cluster.crash(crashed)
    index = cluster.submit(b"create /five")
    cluster.run(ticks=200)

    leaders = cluster.leaders()
    assert len(leaders) == 1
    assert cluster.nodes[leaders[0]].commit_index >= index
    for name in cluster.names:
        if name == crashed:
            continue
        assert any(entry.index == index for entry in cluster.nodes[name].log)
    assert cluster.nodes[crashed].log == ()


def test_a_stale_leader_steps_down_after_healing() -> None:
    cluster = Cluster(seed=11, size=5)
    _settle(cluster)
    stale = cluster.leader().node_id
    cluster.partition({stale}, set(cluster.names) - {stale})

    cluster.run(ticks=600)

    fresh = _leader_other_than(cluster, stale)
    assert cluster.nodes[fresh].current_term > cluster.nodes[stale].current_term
    assert cluster.nodes[stale].role is Role.LEADER, "an isolated leader keeps its role"

    cluster.heal()
    # Half an election timeout: one heartbeat must land, and no node may campaign first.
    cluster.run(ticks=ELECTION_TIMEOUT_MIN // (2 * TICK))

    assert cluster.nodes[stale].role is Role.FOLLOWER
    assert cluster.nodes[stale].current_term == cluster.nodes[fresh].current_term

    cluster.run(ticks=600)

    leaders = cluster.leaders()
    assert len(leaders) == 1
    assert leaders[0] != stale
    assert cluster.nodes[stale].role is Role.FOLLOWER
    assert cluster.nodes[stale].current_term == cluster.top_term()


def test_a_healed_partition_catches_the_minority_side_up() -> None:
    cluster = Cluster(seed=11, size=5)
    _settle(cluster)
    stale = cluster.leader().node_id
    cluster.submit(b"create /shared")
    cluster.run(ticks=200)

    cluster.partition({stale}, set(cluster.names) - {stale})

    orphan = cluster.nodes[stale].submit(b"create /orphan")
    cluster.run(ticks=600)
    fresh = _leader_other_than(cluster, stale)
    cluster.nodes[fresh].submit(b"create /majority")
    cluster.run(ticks=200)

    cluster.crash(fresh)
    cluster.run(ticks=400)
    replacement = _leader_other_than(cluster, stale)
    assert replacement != fresh

    cluster.heal()
    cluster.run(ticks=600)

    leaders = _live_leaders(cluster)
    assert len(leaders) == 1
    current = cluster.nodes[leaders[0]]
    assert orphan == 2
    assert cluster.nodes[stale].log == current.log
    assert all(entry.command != b"create /orphan" for entry in current.log)
    for name in cluster.names:
        if name == fresh:
            continue
        assert cluster.nodes[name].commit_index == current.commit_index
