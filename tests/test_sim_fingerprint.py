import pytest
from conftest import require_non_empty, run_cluster_transcript, transcript_digest


def test_the_transcript_records_raft_state_not_a_ping_exchange() -> None:
    rows = run_cluster_transcript(4417)

    roles = {row.role for row in rows}
    assert {"leader", "follower"} <= roles
    assert max(row.term for row in rows) >= 1
    assert max(row.commit for row in rows) >= 1
    assert max(row.log_length for row in rows) >= 1


def test_the_reference_digest_is_pinned() -> None:
    """A changed digest is a deliberate diff, not a coincidence. Re-derive this
    value whenever simulator behaviour or a seeded decision legitimately
    changes, and say so in the same slice."""
    assert transcript_digest(4417) == "4a270bdb8d151bab"


def test_an_empty_transcript_is_rejected() -> None:
    with pytest.raises(ValueError, match="empty transcript"):
        require_non_empty(())


def test_fifty_cluster_seeds_replay_identically_and_are_never_empty() -> None:
    runs = {seed: run_cluster_transcript(seed) for seed in range(50)}

    assert all(run for run in runs.values())
    mismatched = [seed for seed, run in runs.items() if run != run_cluster_transcript(seed)]
    assert mismatched == []


def test_fifty_cluster_seeds_produce_many_distinct_transcripts() -> None:
    distinct = {repr(run_cluster_transcript(seed)) for seed in range(50)}

    assert len(distinct) > 40
