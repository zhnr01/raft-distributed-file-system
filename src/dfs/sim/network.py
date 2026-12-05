from collections.abc import Callable
from dataclasses import dataclass, field
from random import Random

from dfs.network import Message
from dfs.sim.clock import SimClock

DeliveryHandler = Callable[[str, Message], None]
ReachabilityCheck = Callable[[str], bool]


@dataclass(frozen=True)
class NetworkConditions:
    min_delay: int = 1
    max_delay: int = 1
    drop_probability: float = 0.0
    duplicate_probability: float = 0.0

    def __post_init__(self) -> None:
        _require_delay("min_delay", self.min_delay)
        _require_delay("max_delay", self.max_delay)
        if self.max_delay < self.min_delay:
            raise ValueError("max_delay must not be less than min_delay")
        _require_probability("drop_probability", self.drop_probability)
        _require_probability("duplicate_probability", self.duplicate_probability)


def _require_delay(name: str, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            f"{name} must be an integer number of milliseconds, not {type(value).__name__}"
        )
    if value < 0:
        raise ValueError(f"{name} must not be negative")


def _require_probability(name: str, value: float) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a number, not {type(value).__name__}")
    if not 0.0 <= value <= 1.0:
        raise ValueError(f"{name} must be between 0.0 and 1.0")


@dataclass
class _Partition:
    left: frozenset[str] = field(default_factory=frozenset)
    right: frozenset[str] = field(default_factory=frozenset)

    def blocks(self, sender: str, recipient: str) -> bool:
        return (sender in self.left and recipient in self.right) or (
            sender in self.right and recipient in self.left
        )


class SimNetwork:
    def __init__(
        self,
        clock: SimClock,
        random: Random,
        conditions: NetworkConditions | None = None,
        reachable: ReachabilityCheck | None = None,
    ) -> None:
        self._clock = clock
        self._random = random
        self._conditions = conditions if conditions is not None else NetworkConditions()
        self._reachable = reachable
        self._partition = _Partition()
        self._handlers: list[DeliveryHandler] = []
        self._sent = 0
        self._delivered = 0
        self._dropped_unreachable = 0
        self._dropped_partition = 0
        self._dropped_loss = 0
        self._duplicated = 0

    def subscribe(self, handler: DeliveryHandler) -> None:
        self._handlers.append(handler)

    def shares_randomness_with(self, random: Random) -> bool:
        return self._random is random

    def partition(self, left: set[str], right: set[str]) -> None:
        if not left or not right:
            raise ValueError("a partition needs two non-empty sides; an empty side blocks nothing")
        overlap = left & right
        if overlap:
            raise ValueError(f"partition sides must be disjoint; both contain {sorted(overlap)}")
        self._partition = _Partition(frozenset(left), frozenset(right))

    def heal(self) -> None:
        self._partition = _Partition()

    def send(self, sender: str, recipient: str, message: Message) -> None:
        self._sent += 1
        if not self._accepts(sender) or not self._accepts(recipient):
            self._dropped_unreachable += 1
            return
        if self._partition.blocks(sender, recipient):
            self._dropped_partition += 1
            return
        if self._random.random() < self._conditions.drop_probability:
            self._dropped_loss += 1
            return
        delay = self._random.randint(self._conditions.min_delay, self._conditions.max_delay)
        self._clock.schedule(delay, lambda: self._deliver(sender, recipient, message))

        probability = self._conditions.duplicate_probability
        if probability > 0.0 and self._random.random() < probability:
            self._duplicated += 1
            duplicate_delay = self._random.randint(
                self._conditions.min_delay, self._conditions.max_delay
            )
            self._clock.schedule(duplicate_delay, lambda: self._deliver(sender, recipient, message))

    @property
    def sent(self) -> int:
        return self._sent

    @property
    def delivered(self) -> int:
        return self._delivered

    @property
    def dropped(self) -> int:
        return self._dropped_unreachable + self._dropped_partition + self._dropped_loss

    @property
    def dropped_unreachable(self) -> int:
        return self._dropped_unreachable

    @property
    def dropped_partition(self) -> int:
        return self._dropped_partition

    @property
    def dropped_loss(self) -> int:
        return self._dropped_loss

    @property
    def duplicated(self) -> int:
        return self._duplicated

    def _accepts(self, recipient: str) -> bool:
        return self._reachable is None or self._reachable(recipient)

    def _deliver(self, sender: str, recipient: str, message: Message) -> None:
        if not self._accepts(recipient):
            self._dropped_unreachable += 1
            return
        if self._partition.blocks(sender, recipient):
            self._dropped_partition += 1
            return
        self._delivered += 1
        for handler in tuple(self._handlers):
            handler(recipient, message)
