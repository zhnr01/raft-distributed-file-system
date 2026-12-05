from random import Random

import pytest

from dfs.network import Message
from dfs.sim.clock import SimClock
from dfs.sim.network import NetworkConditions, SimNetwork


def _network(**conditions: object) -> tuple[SimNetwork, SimClock, list[object]]:
    clock = SimClock()
    network = SimNetwork(
        clock,
        Random(1),
        NetworkConditions(**conditions),  # type: ignore[arg-type]
    )
    received: list[object] = []
    network.subscribe(lambda recipient, message: received.append(message))
    return network, clock, received


def test_a_cancelled_timer_does_not_fire_when_it_is_fired_directly() -> None:
    clock = SimClock()
    fired: list[str] = []

    timer = clock.schedule(10, lambda: fired.append("election"))
    timer.cancel()
    timer.fire()

    assert fired == []


def test_a_handler_that_subscribes_during_dispatch_misses_the_current_message() -> None:
    clock = SimClock()
    network = SimNetwork(clock, Random(1), NetworkConditions(min_delay=1, max_delay=1))
    seen: list[tuple[str, str]] = []
    subscribed = {"done": False}

    def late(recipient: str, message: Message) -> None:
        seen.append(("late", str(message)))

    def early(recipient: str, message: Message) -> None:
        seen.append(("early", str(message)))
        if not subscribed["done"]:
            subscribed["done"] = True
            network.subscribe(late)

    network.subscribe(early)
    network.send("a", "b", "one")
    clock.advance(10)
    network.send("a", "b", "two")
    clock.advance(10)

    assert seen == [("early", "one"), ("early", "two"), ("late", "two")]


def test_certain_duplication_delivers_each_message_twice() -> None:
    network, clock, received = _network(min_delay=1, max_delay=1, duplicate_probability=1.0)

    network.send("a", "b", "probe")
    clock.advance(10)

    assert received == ["probe", "probe"]
    assert network.duplicated == 1
    assert network.delivered == 2


def test_duplication_is_off_by_default() -> None:
    network, clock, received = _network(min_delay=1, max_delay=1)

    network.send("a", "b", "probe")
    clock.advance(10)

    assert received == ["probe"]
    assert network.duplicated == 0


def test_a_duplicate_is_not_duplicated_again() -> None:
    network, clock, received = _network(min_delay=1, max_delay=3, duplicate_probability=1.0)

    network.send("a", "b", "probe")
    clock.advance(20)

    assert len(received) == 2


def test_a_duplicate_respects_a_partition_at_delivery() -> None:
    network, clock, received = _network(min_delay=10, max_delay=10, duplicate_probability=1.0)

    network.send("a", "b", "probe")
    network.partition({"a"}, {"b"})
    clock.advance(20)

    assert received == []
    assert network.dropped_partition == 2


def test_an_empty_partition_side_is_rejected() -> None:
    network = SimNetwork(SimClock(), Random(1))

    with pytest.raises(ValueError, match="non-empty"):
        network.partition({"a"}, set())
