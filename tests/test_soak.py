from adversarial import run_adversarial_scenario

SEEDS = 12


def test_twelve_adversarial_seeds_stay_clean() -> None:
    results = [run_adversarial_scenario(seed) for seed in range(SEEDS)]

    assert [result.leaders for result in results if len(result.leaders) != 1] == []
    assert [result.max_commit for result in results if result.max_commit < 1] == []
    assert [result.commands_accepted for result in results if result.commands_accepted < 1] == []


def test_the_scenario_actually_injects_every_failure_it_claims() -> None:
    results = [run_adversarial_scenario(seed) for seed in range(SEEDS)]

    assert sum(result.crashes for result in results) > 0
    assert sum(result.restarts for result in results) > 0
    assert sum(result.partitions for result in results) == SEEDS
    assert sum(result.dropped_loss for result in results) > 0
    assert sum(result.dropped_partition for result in results) > 0
    assert sum(result.dropped_unreachable for result in results) > 0
    assert sum(result.duplicated for result in results) > 0
