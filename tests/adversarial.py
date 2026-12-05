from dataclasses import dataclass
from pathlib import Path

from conftest import Cluster

from dfs.sim.network import NetworkConditions
from dfs.state import LogEntry, Role

SOAK_SIZES = (3, 4, 5)
SOAK_TICK = 10
SOAK_TICKS = 360
SOAK_LAST_SUBMIT = 300
SOAK_FINAL_SUBMIT = 330
SOAK_RECOVERY_LIMIT = 200


def _conditions_for(seed: int) -> NetworkConditions:
    """Sweep the adversity with the seed: 4-12% loss, 1-4% duplication and a
    delay spread of 4-6 ticks, so 1,000 seeds are not one network repeated."""
    return NetworkConditions(
        min_delay=1,
        max_delay=4 + seed % 3,
        drop_probability=0.04 + 0.04 * (seed % 3),
        duplicate_probability=0.01 + 0.01 * (seed % 4),
    )


@dataclass(frozen=True)
class SoakResult:
    seed: int
    size: int
    leaders: tuple[str, ...]
    top_term: int
    max_commit: int
    commands_accepted: int
    crashes: int
    restarts: int
    partitions: int
    sent: int
    delivered: int
    dropped_loss: int
    dropped_partition: int
    dropped_unreachable: int
    duplicated: int


def run_adversarial_scenario(
    seed: int,
    ticks: int = SOAK_TICKS,
    conditions: NetworkConditions | None = None,
    storage_dir: Path | None = None,
) -> SoakResult:
    """A seeded adversarial run.

    The seed chooses the cluster size (3, 4 or 5) and jitters every fault time,
    so 1,000 seeds explore different quorums and different interleavings rather
    than one script under different network luck. The run loses and duplicates
    messages, kills the leader and a follower, writes to whichever leader is
    visible (including a minority leader), cuts a majority/minority partition,
    kills the majority leader during it, heals, restarts the dead leader, and
    then requires one leader whose log every node holds.
    """
    size = SOAK_SIZES[seed % len(SOAK_SIZES)]
    cluster = Cluster(
        seed,
        size=size,
        storage_dir=storage_dir,
        conditions=conditions if conditions is not None else _conditions_for(seed),
    )
    simulation = cluster.simulation
    split = size // 2
    majority = set(cluster.names[split:])
    jitter = seed % 7
    crashed: set[str] = set()
    commands = crashes = restarts = partitions = 0

    def crash(name: str) -> None:
        nonlocal crashes
        if simulation.is_running(name):
            cluster.crash(name)
            crashed.add(name)
            crashes += 1

    def restart_all() -> None:
        nonlocal restarts
        for name in sorted(crashed):
            cluster.restart(name)
            crashed.discard(name)
            restarts += 1

    def majority_leader() -> str | None:
        for name in cluster.names:
            if name in majority and cluster.nodes[name].role is Role.LEADER:
                return name
        return None

    def submit_somewhere(tick: int) -> None:
        nonlocal commands
        leaders = [name for name in cluster.names if cluster.nodes[name].role is Role.LEADER]
        if not leaders:
            return
        cluster.nodes[leaders[seed % len(leaders)]].submit(f"seed-{seed}-tick-{tick}".encode())
        commands += 1

    leader_crash_at = 55 + jitter
    follower_crash_at = 135 + jitter
    first_restart_at = 175 + jitter
    partition_at = 195 + jitter
    majority_crash_at = 215 + jitter
    heal_at = 275 + jitter
    restart_at = 295 + jitter

    for tick in range(1, ticks + 1):
        if tick % 20 == 0 and tick <= SOAK_LAST_SUBMIT:
            submit_somewhere(tick)
        if tick == SOAK_FINAL_SUBMIT:
            submit_somewhere(tick)
        if tick == leader_crash_at:
            leaders = cluster.leaders()
            if len(leaders) == 1:
                crash(leaders[0])
        if tick == follower_crash_at:
            followers = [
                name
                for name in cluster.names
                if cluster.nodes[name].role is not Role.LEADER and simulation.is_running(name)
            ]
            if followers:
                crash(followers[-1])
        if tick == first_restart_at:
            restart_all()
        if tick == partition_at:
            cluster.partition(set(cluster.names[:split]), set(cluster.names[split:]))
            partitions += 1
        if tick == majority_crash_at:
            name = majority_leader()
            if name is not None:
                crash(name)
        if tick == heal_at:
            cluster.heal()
        if tick == restart_at:
            restart_all()
        simulation.run_until(tick * SOAK_TICK)

    # Bounded convergence: within SOAK_RECOVERY_LIMIT ticks there must be one
    # leader whose committed prefix every live node holds. A leader that appears
    # and is then deposed is a transient, not a failure, so this is a poll
    # rather than a snapshot at one arbitrary instant.
    limit = tick + SOAK_RECOVERY_LIMIT
    converged = False
    reason = "no run"
    while tick < limit:
        leaders = cluster.leaders()
        if len(leaders) == 1:
            leader = cluster.nodes[leaders[0]]
            committed = [entry for entry in leader.log if entry.index <= leader.commit_index]
            stale = [
                name for name in cluster.names if not _holds(cluster.nodes[name].log, committed)
            ]
            if not stale:
                converged = True
                break
            reason = f"leader {leaders[0]} committed through {leader.commit_index}; stale {stale}"
        else:
            reason = f"leaders {leaders}"
        tick += 1
        simulation.run_until(tick * SOAK_TICK)
    if not converged:
        raise AssertionError(
            f"seed {seed}: no repaired single leader within {SOAK_RECOVERY_LIMIT} "
            f"ticks of the last fault: {reason}"
        )

    return SoakResult(
        seed=seed,
        size=size,
        leaders=leaders,
        top_term=cluster.top_term(),
        max_commit=max(node.commit_index for node in cluster.nodes.values()),
        commands_accepted=commands,
        crashes=crashes,
        restarts=restarts,
        partitions=partitions,
        sent=simulation.network.sent,
        delivered=simulation.network.delivered,
        dropped_loss=simulation.network.dropped_loss,
        dropped_partition=simulation.network.dropped_partition,
        dropped_unreachable=simulation.network.dropped_unreachable,
        duplicated=simulation.network.duplicated,
    )


def _holds(log: tuple[LogEntry, ...], committed: list[LogEntry]) -> bool:
    held = {entry.index: entry for entry in log}
    return all(held.get(entry.index) == entry for entry in committed)
