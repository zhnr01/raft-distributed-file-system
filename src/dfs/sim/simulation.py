from collections.abc import Callable
from random import Random

from dfs.invariants import InvariantChecker, InvariantViolated
from dfs.network import Message
from dfs.sim.clock import SimClock
from dfs.sim.network import NetworkConditions, SimNetwork
from dfs.state import ClusterState

ReceiveHandler = Callable[[Message], None]
Observer = Callable[[], ClusterState]
StopHandler = Callable[[], None]

NETWORK_STREAM = "network"


class Simulation:
    def __init__(self, seed: int, conditions: NetworkConditions | None = None) -> None:
        self._seed = seed
        self._streams: dict[str, Random] = {}
        self.clock = SimClock()
        self.network = SimNetwork(
            self.clock, self.rng(NETWORK_STREAM), conditions, self._is_reachable
        )
        self._handlers: dict[str, ReceiveHandler] = {}
        self._stops: dict[str, StopHandler | None] = {}
        self._crashed: set[str] = set()
        self._observer: Observer | None = None
        self._checker = InvariantChecker()
        self.network.subscribe(self._dispatch)

    @property
    def seed(self) -> int:
        return self._seed

    def rng(self, stream: str) -> Random:
        """A deterministic PRNG per consumer, so one node's draws cannot shift
        another node's election timeout or the network's loss decisions."""
        if stream not in self._streams:
            self._streams[stream] = Random(f"{self._seed}:{stream}")
        return self._streams[stream]

    def register(self, name: str, handler: ReceiveHandler, stop: StopHandler | None = None) -> None:
        if name in self._handlers:
            raise ValueError(f"node {name} is already registered")
        self._handlers[name] = handler
        self._stops[name] = stop

    def observe(self, observer: Observer) -> None:
        self._observer = observer

    def crash(self, name: str) -> None:
        self._require_registered(name)
        self._crashed.add(name)
        stop = self._stops[name]
        if stop is not None:
            stop()

    def restart(
        self,
        name: str,
        handler: ReceiveHandler | None = None,
        stop: StopHandler | None = None,
    ) -> None:
        self._require_registered(name)
        if handler is not None:
            self._handlers[name] = handler
        if stop is not None:
            self._stops[name] = stop
        self._crashed.discard(name)

    def is_running(self, name: str) -> bool:
        return name in self._handlers and name not in self._crashed

    def _is_reachable(self, name: str) -> bool:
        return name not in self._crashed

    def step(self) -> bool:
        fired = self.clock.step()
        if fired:
            self._check_invariants()
        return fired

    def run_until(self, deadline: int) -> None:
        if deadline < self.clock.now():
            raise ValueError("deadline must not precede the current time")
        while True:
            due = self.clock.next_due()
            if due is None or due > deadline:
                break
            self.step()
        self.clock.advance(deadline - self.clock.now())

    def _require_registered(self, name: str) -> None:
        if name not in self._handlers:
            raise KeyError(f"node {name} is not registered")

    def _check_invariants(self) -> None:
        if self._observer is None:
            return
        cluster = self._observer()
        self._require_complete_coverage(cluster)
        for violation in self._checker.check(cluster):
            raise InvariantViolated(violation, seed=self._seed, time=self.clock.now())

    def _require_complete_coverage(self, cluster: ClusterState) -> None:
        observed = {node.node_id for node in cluster.nodes}
        registered_names = set(self._handlers)
        missing = sorted(registered_names - observed)
        if missing:
            raise ValueError(
                f"the observer omitted {missing} at t={self.clock.now()}; an incomplete "
                "snapshot silently weakens every invariant"
            )
        unknown = sorted(observed - registered_names)
        if unknown:
            raise ValueError(
                f"the observer reported {unknown} at t={self.clock.now()}, which are not "
                "registered nodes"
            )
        registered = len(self._handlers)
        reported = cluster.effective_cluster_size()
        if reported != registered:
            raise ValueError(
                f"the observer reports a cluster of {reported} at t={self.clock.now()}, "
                f"but {registered} nodes are registered; a quorum computed from a "
                "snapshot size would be the wrong quorum"
            )

    def _dispatch(self, recipient: str, message: Message) -> None:
        handler = self._handlers.get(recipient)
        if handler is not None:
            handler(message)
