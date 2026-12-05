from conftest import ManualClock, SilentNetwork, build_node

from dfs.messages import AppendEntries, AppendEntriesResponse, RequestVoteResponse
from dfs.raft import RaftNode
from dfs.state import LogEntry, Role


def _leader(
    seed_grants: tuple[str, ...] = ("n2", "n3"),
) -> tuple[RaftNode, ManualClock, SilentNetwork]:
    node, clock, network = build_node()
    clock.fire_every_live_timer()
    for voter in seed_grants:
        node.receive(RequestVoteResponse(term=1, voter_id=voter, vote_granted=True))
    assert node.role is Role.LEADER
    return node, clock, network


def test_a_higher_term_response_from_a_non_peer_cannot_depose_a_leader() -> None:
    node, _, _ = _leader()

    node.receive(
        AppendEntriesResponse(
            term=99, voter_id="intruder", success=True, conflict_index=0, acknowledged_index=1
        )
    )

    assert node.current_term == 1
    assert node.role is Role.LEADER


def test_a_non_peer_refusal_neither_raises_nor_moves_a_progress_index() -> None:
    node, _, network = _leader()
    sent_before = len(network.sent)

    node.receive(
        AppendEntriesResponse(
            term=1, voter_id="intruder", success=False, conflict_index=0, acknowledged_index=0
        )
    )

    assert node.next_index == {"n2": 1, "n3": 1}
    assert len(network.sent) == sent_before


def test_a_vote_from_a_non_peer_cannot_elect_a_candidate() -> None:
    node, clock, _ = build_node()
    clock.fire_every_live_timer()
    assert node.role is Role.CANDIDATE

    node.receive(RequestVoteResponse(term=1, voter_id="intruder", vote_granted=True))

    assert node.role is Role.CANDIDATE


def test_a_non_contiguous_batch_is_refused_and_stores_nothing() -> None:
    node, _, _ = build_node(name="n2", peers=("n1", "n3"))

    reply = node.receive(
        AppendEntries(
            term=1,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=(
                LogEntry(term=1, index=2, command=b"second"),
                LogEntry(term=1, index=3, command=b"third"),
            ),
            leader_commit=0,
        )
    )

    assert isinstance(reply, AppendEntriesResponse)
    assert reply.success is False
    assert node.log == ()


def test_a_contiguous_batch_is_still_accepted() -> None:
    node, _, _ = build_node(name="n2", peers=("n1", "n3"))

    reply = node.receive(
        AppendEntries(
            term=1,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=(
                LogEntry(term=1, index=1, command=b"first"),
                LogEntry(term=1, index=2, command=b"second"),
            ),
            leader_commit=0,
        )
    )

    assert isinstance(reply, AppendEntriesResponse)
    assert reply.success is True
    assert [entry.index for entry in node.log] == [1, 2]


def test_the_first_entry_a_node_writes_is_index_one() -> None:
    """Index 0 is the 'no entry' sentinel at the protocol boundary. The checker
    still accepts an observed zero-origin log (U2), but RaftNode never produces
    one; this pins that half of the contract."""
    node, _, _ = _leader()

    index = node.submit(b"first command")

    assert index == 1
    assert [entry.index for entry in node.log] == [1]
