import pytest

from dfs.network import Message
from dfs.sim.simulation import Simulation
from dfs.state import ClusterState, NodeState, Role

ROSTER = ("n1", "n2")


def _quiet_cluster() -> ClusterState:
    return ClusterState(
        nodes=tuple(
            NodeState(
                node_id=name,
                current_term=1,
                role=Role.FOLLOWER,
                log=(),
                commit_index=0,
            )
            for name in ROSTER
        )
    )


def test_a_delivery_handler_cannot_run_the_simulation() -> None:
    """The handler runs inside Timer.fire, where the clock's own guard already
    fires. Pinning the failure at the simulation seam means the message must
    name the simulation, not the clock: the observer path has no clock guard."""
    simulation = Simulation(seed=5)
    delivered: list[Message] = []

    def handler(message: Message) -> None:
        with pytest.raises(RuntimeError, match="must not drive the simulation"):
            simulation.run_until(simulation.clock.now() + 10)
        with pytest.raises(RuntimeError, match="must not drive the simulation"):
            simulation.step()
        delivered.append(message)

    simulation.register("n1", handler)
    simulation.register("n2", lambda message: None)
    simulation.network.send("n2", "n1", "ping")

    simulation.run_until(10)

    assert delivered == ["ping"]
    assert simulation.clock.now() == 10


@pytest.mark.parametrize("entry", ["step", "run_until"])
def test_an_observer_cannot_run_the_simulation(entry: str) -> None:
    """The observer is called by run_until before the clock is touched, so the
    clock's _advancing flag is False here. The flag allows exactly one nested
    attempt: without a guard the test reports DID NOT RAISE or a moved clock
    instead of recursing."""
    simulation = Simulation(seed=11)
    for name in ROSTER:
        simulation.register(name, lambda message: None)
    simulation.clock.schedule(10, lambda: None)
    calls: list[str] = []

    def observe() -> ClusterState:
        calls.append(entry)
        if len(calls) == 1:
            if entry == "step":
                simulation.step()
            else:
                simulation.run_until(simulation.clock.now() + 5)
        return _quiet_cluster()

    simulation.observe(observe)

    with pytest.raises(RuntimeError, match="must not drive the simulation"):
        simulation.run_until(20)

    assert calls == [entry]
    assert simulation.clock.now() == 0


def test_an_observer_cannot_drive_a_single_step() -> None:
    """A bare Simulation.step() is a public driver too. The observer runs after
    clock.step() has returned, so the clock's flag is clear; only the simulation
    guard can reject the nested run."""
    simulation = Simulation(seed=13)
    for name in ROSTER:
        simulation.register(name, lambda message: None)
    simulation.clock.schedule(10, lambda: None)
    calls: list[int] = []
    attempt_time: list[int] = []

    def observe() -> ClusterState:
        calls.append(simulation.clock.now())
        if len(calls) == 1:
            attempt_time.append(simulation.clock.now())
            simulation.run_until(simulation.clock.now() + 5)
        return _quiet_cluster()

    simulation.observe(observe)

    with pytest.raises(RuntimeError, match="must not drive the simulation"):
        simulation.step()

    assert calls == [10]
    assert attempt_time == [10]
    assert simulation.clock.now() == 10


def test_a_single_run_still_works_after_the_guard() -> None:
    simulation = Simulation(seed=7)
    for name in ROSTER:
        simulation.register(name, lambda message: None)
    observed: list[int] = []

    def observe() -> ClusterState:
        observed.append(simulation.clock.now())
        return _quiet_cluster()

    simulation.observe(observe)
    for delay in (10, 20, 30):
        simulation.clock.schedule(delay, lambda: None)

    simulation.run_until(50)

    assert observed == [0, 10, 20, 30, 50]
