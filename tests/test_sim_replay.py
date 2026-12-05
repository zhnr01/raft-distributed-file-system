from conftest import run_scripted_exchange


def test_same_seed_replays_an_identical_exchange() -> None:
    assert run_scripted_exchange(4417) == run_scripted_exchange(4417)


def test_different_seeds_produce_different_exchanges() -> None:
    transcripts = {seed: tuple(run_scripted_exchange(seed)) for seed in range(40)}

    assert len(set(transcripts.values())) > 1


def test_the_exchange_delivers_on_at_least_one_seed() -> None:
    """A 10% loss rate can empty a six-message exchange on a given seed; that is
    correct behaviour, so liveness is asserted across seeds, not on one."""
    delivering = [seed for seed in range(20) if run_scripted_exchange(seed)]

    assert delivering != []
