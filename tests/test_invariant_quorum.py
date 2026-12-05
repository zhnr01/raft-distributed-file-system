import pytest
from conftest import Cluster

from dfs.invariants import Invariant, InvariantChecker
from dfs.state import ClusterState, LogEntry, NodeState, Role


def _entry(index: int = 1, term: int = 1) -> LogEntry:
    return LogEntry(term=term, index=index, command=b"x")


def _node(
    node_id: str,
    term: int,
    role: Role,
    log: tuple[LogEntry, ...] = (),
    commit: int = 0,
) -> NodeState:
    return NodeState(
        node_id=node_id,
        current_term=term,
        role=role,
        log=log,
        commit_index=commit,
    )


def test_two_holders_in_a_five_node_cluster_are_not_a_quorum() -> None:
    checker = InvariantChecker()
    entry = _entry()
    leader = _node("n1", 1, Role.LEADER, (entry,), 1)
    holder = _node("n2", 1, Role.FOLLOWER, (entry,), 1)

    checker.check(ClusterState(nodes=(leader, holder), cluster_size=5))

    usurper = _node("n5", 2, Role.LEADER)
    assert checker.check(ClusterState(nodes=(usurper,), cluster_size=5)) == ()


def test_three_holders_in_a_five_node_cluster_do_form_a_quorum() -> None:
    checker = InvariantChecker()
    entry = _entry()
    leader = _node("n1", 1, Role.LEADER, (entry,), 1)
    holders = tuple(_node(f"n{number}", 1, Role.FOLLOWER, (entry,), 1) for number in (2, 3))

    checker.check(ClusterState(nodes=(leader, *holders), cluster_size=5))

    usurper = _node("n4", 2, Role.LEADER)
    violations = checker.check(ClusterState(nodes=(usurper,), cluster_size=5))

    assert [violation.invariant for violation in violations] == [Invariant.LEADER_COMPLETENESS]


def test_a_cluster_size_smaller_than_the_observation_is_rejected() -> None:
    with pytest.raises(ValueError, match="smaller than"):
        ClusterState(
            nodes=(_node("n1", 1, Role.LEADER), _node("n2", 1, Role.FOLLOWER)),
            cluster_size=1,
        )


def test_a_hand_built_snapshot_without_a_size_keeps_the_observed_count() -> None:
    cluster = ClusterState(nodes=(_node("n1", 1, Role.LEADER), _node("n2", 1, Role.FOLLOWER)))

    assert cluster.effective_cluster_size() == 2


def test_the_cluster_fixture_reports_its_real_size_in_every_snapshot() -> None:
    cluster = Cluster(seed=1, size=5)

    assert cluster.snapshot().cluster_size == 5
