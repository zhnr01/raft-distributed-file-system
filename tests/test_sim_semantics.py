from random import Random

import pytest

from dfs.invariants import InvariantViolated
from dfs.sim.clock import SimClock
from dfs.sim.network import NetworkConditions, SimNetwork
from dfs.sim.simulation import EventBudgetExceeded, Simulation
from dfs.state import ClusterState, NodeState, Role


def _node(node_id: str, role: Role = Role.FOLLOWER, term: int = 1) -> NodeState:
    return NodeState(node_id=node_id, current_term=term, role=role, log=(), commit_index=0)


def _two_leaders() -> ClusterState:
    return ClusterState(nodes=(_node("n1", Role.LEADER, 5), _node("n2", Role.LEADER, 5)))


def _quiet_cluster() -> ClusterState:
    return ClusterState(nodes=(_node("n1"), _node("n2")))


def test_a_partition_stops_a_message_that_is_already_in_flight() -> None:
    clock = SimClock()
    network = SimNetwork(clock, Random(1), NetworkConditions(min_delay=10, max_delay=10))
    inbox: list[object] = []
    network.subscribe(lambda recipient, message: inbox.append(message))

    network.send("a", "b", "in flight")
    network.partition({"a"}, {"b"})
    clock.advance(20)

    assert inbox == []
    assert network.dropped_partition == 1
    assert network.delivered == 0


def test_a_message_sent_while_healed_is_delivered_after_the_partition_is_gone() -> None:
    clock = SimClock()
    network = SimNetwork(clock, Random(1), NetworkConditions(min_delay=10, max_delay=10))
    inbox: list[object] = []
    network.subscribe(lambda recipient, message: inbox.append(message))

    network.partition({"a"}, {"b"})
    network.heal()
    network.send("a", "b", "after healing")
    clock.advance(20)

    assert inbox == ["after healing"]


def test_each_drop_cause_has_its_own_counter() -> None:
    clock = SimClock()
    unreachable = SimNetwork(
        clock,
        Random(1),
        NetworkConditions(min_delay=1, max_delay=1),
        reachable=lambda name: name != "b",
    )
    unreachable.send("a", "b", "down")
    assert unreachable.dropped_unreachable == 1

    partitioned = SimNetwork(clock, Random(1), NetworkConditions(min_delay=1, max_delay=1))
    partitioned.partition({"a"}, {"b"})
    partitioned.send("a", "b", "cut")
    assert partitioned.dropped_partition == 1

    lossy = SimNetwork(
        clock, Random(1), NetworkConditions(min_delay=1, max_delay=1, drop_probability=1.0)
    )
    lossy.send("a", "b", "lost")
    assert lossy.dropped_loss == 1
    assert lossy.dropped == 1


def test_a_runaway_callback_loop_hits_the_event_budget() -> None:
    simulation = Simulation(seed=1, event_budget=5)
    remaining = {"count": 20}

    def storm() -> None:
        if remaining["count"] > 0:
            remaining["count"] -= 1
            simulation.clock.schedule(0, storm)

    simulation.clock.schedule(0, storm)

    with pytest.raises(EventBudgetExceeded, match="budget of 5"):
        simulation.run_until(10)


def test_a_short_run_stays_within_its_budget() -> None:
    simulation = Simulation(seed=1, event_budget=10)
    for _ in range(3):
        simulation.clock.schedule(1, lambda: None)

    simulation.run_until(100)

    assert simulation.clock.now() == 100


def test_the_invariants_are_checked_before_the_first_event() -> None:
    """The state is already violating at t=0 and clean by the deadline, so only
    a check before the first event can catch it."""
    simulation = Simulation(seed=1)
    current = {"state": _two_leaders()}
    simulation.register("n1", lambda message: None)
    simulation.register("n2", lambda message: None)
    simulation.observe(lambda: current["state"])
    simulation.clock.schedule(10, lambda: current.update(state=_quiet_cluster()))

    with pytest.raises(InvariantViolated):
        simulation.run_until(10)


def test_the_invariants_are_checked_at_the_deadline_with_no_events() -> None:
    simulation = Simulation(seed=1)
    simulation.register("n1", lambda message: None)
    simulation.register("n2", lambda message: None)
    simulation.observe(lambda: _two_leaders() if simulation.clock.now() == 50 else _quiet_cluster())

    with pytest.raises(InvariantViolated):
        simulation.run_until(50)


@pytest.mark.parametrize("value", [0.5, "1", True])
def test_a_non_integer_delay_is_rejected(value: object) -> None:
    with pytest.raises(TypeError, match="min_delay"):
        NetworkConditions(min_delay=value)  # type: ignore[arg-type]


def test_a_non_numeric_drop_probability_is_rejected() -> None:
    with pytest.raises(TypeError, match="drop_probability"):
        NetworkConditions(drop_probability="0.5")  # type: ignore[arg-type]


@pytest.mark.parametrize("seed", ["1", 0.5, True])
def test_a_non_integer_seed_is_rejected(seed: object) -> None:
    with pytest.raises(TypeError, match="seed"):
        Simulation(seed=seed)  # type: ignore[arg-type]
