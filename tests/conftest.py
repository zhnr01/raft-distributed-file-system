import hashlib
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from dfs.clock import Callback, Timer
from dfs.network import Message
from dfs.raft import RaftNode
from dfs.sim.network import NetworkConditions
from dfs.sim.simulation import Simulation
from dfs.state import ClusterState, Role
from dfs.storage import FileStorage, PersistentState, Storage

PING_LIMIT = 6
ELECTION_TIMEOUT_MIN = 150
ELECTION_TIMEOUT_MAX = 300
HEARTBEAT_INTERVAL = 50
TICK = 10
TRANSCRIPT_SIZE = 5
TRANSCRIPT_TICKS = 200
TRANSCRIPT_SUBMIT_AT = (40, 80, 120, 160)
TRANSCRIPT_CONDITIONS = NetworkConditions(min_delay=1, max_delay=4, drop_probability=0.05)


class MemoryStorage:
    def __init__(self) -> None:
        self._state = PersistentState(current_term=0, voted_for=None, log=())
        self.saves = 0

    def save(self, state: PersistentState) -> None:
        self._state = state
        self.saves += 1

    def load(self) -> PersistentState:
        return self._state


class OrderingStorage:
    def __init__(self, timeline: list[str]) -> None:
        self._timeline = timeline
        self._state = PersistentState(current_term=0, voted_for=None, log=())

    def save(self, state: PersistentState) -> None:
        self._timeline.append("save")
        self._state = state

    def load(self) -> PersistentState:
        return self._state


class PingNode:
    def __init__(self, name: str, peer: str, simulation: Simulation) -> None:
        self.name = name
        self.peer = peer
        self.transcript: list[tuple[int, str]] = []
        self._simulation = simulation

    def receive(self, message: Message) -> None:
        text = str(message)
        self.transcript.append((self._simulation.clock.now(), text))
        count = int(text.split("-")[1])
        if count < PING_LIMIT:
            self._simulation.network.send(self.name, self.peer, f"ping-{count + 1}")

    def start(self) -> None:
        self._simulation.network.send(self.name, self.peer, "ping-0")


def run_scripted_exchange(seed: int) -> list[tuple[int, str]]:
    conditions = NetworkConditions(min_delay=1, max_delay=40, drop_probability=0.1)
    simulation = Simulation(seed=seed, conditions=conditions)
    first = PingNode("a", "b", simulation)
    second = PingNode("b", "a", simulation)
    simulation.register("a", first.receive)
    simulation.register("b", second.receive)

    first.start()
    simulation.run_until(2000)

    return first.transcript + second.transcript


class ManualTimer:
    def __init__(self, due: int, callback: Callback) -> None:
        self._due = due
        self._callback = callback
        self._cancelled = False

    @property
    def due(self) -> int:
        return self._due

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    def cancel(self) -> None:
        self._cancelled = True

    def fire(self) -> None:
        if not self._cancelled:
            self._callback()


class ManualClock:
    def __init__(self) -> None:
        self._now = 0
        self.timers: list[ManualTimer] = []

    def now(self) -> int:
        return self._now

    def schedule(self, delay: int, callback: Callback) -> Timer:
        timer = ManualTimer(self._now + delay, callback)
        self.timers.append(timer)
        return timer

    def fire(self, timer: ManualTimer) -> None:
        self._now = timer.due
        timer.fire()

    def fire_latest(self) -> None:
        self.fire(self.timers[-1])

    def fire_every_live_timer(self) -> None:
        for timer in list(self.timers):
            if not timer.cancelled:
                self.fire(timer)


class SilentNetwork:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, object]] = []

    def send(self, sender: str, recipient: str, message: Message) -> None:
        self.sent.append((sender, recipient, message))

    def to(self, recipient: str) -> list[object]:
        return [message for _, target, message in self.sent if target == recipient]


def build_node(
    name: str = "n1",
    peers: tuple[str, ...] = ("n2", "n3"),
    clock: ManualClock | None = None,
    network: SilentNetwork | None = None,
    storage: Storage | None = None,
) -> tuple[RaftNode, ManualClock, SilentNetwork]:
    resolved_clock = clock if clock is not None else ManualClock()
    resolved_network = network if network is not None else SilentNetwork()
    node = RaftNode(
        node_id=name,
        peers=peers,
        clock=resolved_clock,
        network=resolved_network,
        storage=storage if storage is not None else MemoryStorage(),
        election_timeout_min=ELECTION_TIMEOUT_MIN,
        election_timeout_max=ELECTION_TIMEOUT_MAX,
        heartbeat_interval=HEARTBEAT_INTERVAL,
    )
    return node, resolved_clock, resolved_network


def role_of(node: RaftNode) -> Role:
    return node.role


@dataclass
class ElectionOutcome:
    seed: int
    leaders: tuple[str, ...]
    top_term: int


class Cluster:
    def __init__(
        self,
        seed: int,
        size: int = 3,
        storage_dir: Path | None = None,
        conditions: NetworkConditions | None = None,
    ) -> None:
        self.simulation = Simulation(
            seed=seed,
            conditions=conditions
            if conditions is not None
            else NetworkConditions(min_delay=1, max_delay=5),
        )
        self.names = tuple(f"n{index}" for index in range(1, size + 1))
        self.nodes: dict[str, RaftNode] = {}
        self._storage_dir = storage_dir
        self.storages: dict[str, Storage] = {}
        for name in self.names:
            self.storages[name] = self._fresh_storage(name)
            self.nodes[name] = self._build(name, self.storages[name])
            self.simulation.register(name, self._handler_for(name), self.nodes[name].stop)
        self.simulation.observe(self.snapshot)

    def _handler_for(self, name: str) -> Callable[[Message], None]:
        def receive(message: Message) -> None:
            self.nodes[name].receive(message)

        return receive

    def _fresh_storage(self, name: str) -> Storage:
        if self._storage_dir is None:
            return MemoryStorage()
        return FileStorage(self._storage_dir / f"{name}.state")

    def _build(self, name: str, storage: Storage) -> RaftNode:
        return RaftNode(
            node_id=name,
            peers=tuple(other for other in self.names if other != name),
            clock=self.simulation.clock,
            network=self.simulation.network,
            storage=storage,
            election_timeout_min=ELECTION_TIMEOUT_MIN,
            election_timeout_max=ELECTION_TIMEOUT_MAX,
            heartbeat_interval=HEARTBEAT_INTERVAL,
            random=self.simulation.rng(f"node:{name}"),
        )

    def restart(self, name: str) -> None:
        if self.simulation.is_running(name):
            raise ValueError(f"node {name} is running; crash it before restarting")
        if self._storage_dir is not None:
            self.storages[name] = self._fresh_storage(name)
        self.nodes[name] = self._build(name, self.storages[name])
        self.simulation.restart(name, self._handler_for(name), self.nodes[name].stop)

    def crash(self, name: str) -> None:
        self.simulation.crash(name)

    def partition(self, left: set[str], right: set[str]) -> None:
        self.simulation.network.partition(left, right)

    def heal(self) -> None:
        self.simulation.network.heal()

    def snapshot(self) -> ClusterState:
        return ClusterState(
            nodes=tuple(self.nodes[name].state() for name in self.names),
            cluster_size=len(self.names),
        )

    def run(self, ticks: int) -> None:
        for _ in range(ticks):
            self.simulation.run_until(self.simulation.clock.now() + TICK)

    def leaders(self) -> tuple[str, ...]:
        return tuple(name for name in self.names if self.nodes[name].role is Role.LEADER)

    def leader(self) -> RaftNode:
        found = self.leaders()
        if len(found) != 1:
            raise AssertionError(f"expected exactly one leader, found {found}")
        return self.nodes[found[0]]

    def submit(self, command: bytes) -> int:
        return self.leader().submit(command)

    def top_term(self) -> int:
        return max(node.current_term for node in self.nodes.values())


def elect(seed: int, size: int = 3, ticks: int = 200) -> ElectionOutcome:
    cluster = Cluster(seed, size)
    cluster.run(ticks)
    return ElectionOutcome(seed=seed, leaders=cluster.leaders(), top_term=cluster.top_term())


@dataclass(frozen=True)
class TranscriptRow:
    tick: int
    node: str
    role: str
    term: int
    commit: int
    log_length: int


def require_non_empty(rows: Iterable[TranscriptRow]) -> tuple[TranscriptRow, ...]:
    resolved = tuple(rows)
    if not resolved:
        raise ValueError("empty transcript: the fingerprint would hash nothing")
    return resolved


def run_cluster_transcript(
    seed: int,
    size: int = TRANSCRIPT_SIZE,
    ticks: int = TRANSCRIPT_TICKS,
) -> tuple[TranscriptRow, ...]:
    """Per-tick Raft state for every node, so a digest over this sees elections,
    terms, commits and replication — not just that two messages crossed."""
    cluster = Cluster(seed, size=size, conditions=TRANSCRIPT_CONDITIONS)
    rows: list[TranscriptRow] = []
    for tick in range(1, ticks + 1):
        cluster.simulation.run_until(tick * TICK)
        if tick in TRANSCRIPT_SUBMIT_AT and len(cluster.leaders()) == 1:
            cluster.submit(f"command-{tick}".encode())
        for name in cluster.names:
            node = cluster.nodes[name]
            rows.append(
                TranscriptRow(
                    tick=tick,
                    node=name,
                    role=node.role.value,
                    term=node.current_term,
                    commit=node.commit_index,
                    log_length=len(node.log),
                )
            )
    return require_non_empty(rows)


def transcript_digest(seed: int) -> str:
    return hashlib.sha256(repr(run_cluster_transcript(seed)).encode()).hexdigest()[:16]
