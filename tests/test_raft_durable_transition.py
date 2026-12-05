import os
from pathlib import Path

import pytest
from conftest import build_node

from dfs.messages import AppendEntries, RequestVote, RequestVoteResponse
from dfs.state import LogEntry, Role
from dfs.storage import FileStorage, PersistentState


class SwitchableStorage:
    """Accepts saves until told to fail, like a disk that fills during a run."""

    def __init__(self) -> None:
        self._state = PersistentState(current_term=0, voted_for=None, log=())
        self.fail = False
        self.saves = 0

    def save(self, state: PersistentState) -> None:
        if self.fail:
            raise OSError("disk is full")
        self.saves += 1
        self._state = state

    def load(self) -> PersistentState:
        return self._state


def test_a_failed_save_leaves_the_term_and_vote_unchanged() -> None:
    storage = SwitchableStorage()
    node, _, network = build_node(storage=storage)
    storage.fail = True

    with pytest.raises(OSError):
        node.receive(RequestVote(term=5, candidate_id="n2", last_log_index=0, last_log_term=0))

    assert node.current_term == 0
    assert node.voted_for is None
    assert network.sent == []


def test_a_failed_save_on_an_append_leaves_the_log_empty_and_sends_no_reply() -> None:
    storage = SwitchableStorage()
    node, _, network = build_node(name="n2", peers=("n1", "n3"), storage=storage)
    node.receive(
        AppendEntries(
            term=1,
            leader_id="n1",
            prev_log_index=0,
            prev_log_term=0,
            entries=(),
            leader_commit=0,
        )
    )
    replies_before = len(network.to("n1"))
    storage.fail = True

    with pytest.raises(OSError):
        node.receive(
            AppendEntries(
                term=1,
                leader_id="n1",
                prev_log_index=0,
                prev_log_term=0,
                entries=(LogEntry(term=1, index=1, command=b"x"),),
                leader_commit=0,
            )
        )

    assert node.log == ()
    assert len(network.to("n1")) == replies_before


def test_a_candidate_does_not_take_the_role_before_its_term_is_durable() -> None:
    storage = SwitchableStorage()
    node, clock, _ = build_node(storage=storage)
    storage.fail = True

    with pytest.raises(OSError):
        clock.fire_every_live_timer()

    assert node.role is Role.FOLLOWER
    assert node.current_term == 0


def test_a_failed_save_on_submit_keeps_the_command_out_of_the_log() -> None:
    storage = SwitchableStorage()
    node, clock, _ = build_node(storage=storage)
    clock.fire_every_live_timer()
    node.receive(RequestVoteResponse(term=1, voter_id="n2", vote_granted=True))
    node.receive(RequestVoteResponse(term=1, voter_id="n3", vote_granted=True))
    assert node.role is Role.LEADER
    before = node.log
    storage.fail = True

    with pytest.raises(OSError):
        node.submit(b"command")

    assert node.log == before


def test_a_save_fsyncs_the_parent_directory_after_the_rename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[str] = []
    fake_fd = 4242
    real_open, real_close, real_fsync, real_replace = os.open, os.close, os.fsync, os.replace

    def open_(path: object, flags: int, *args: object, **kwargs: object) -> int:
        if str(path) == str(tmp_path):
            events.append("open-dir")
            return fake_fd
        return real_open(path, flags, *args, **kwargs)  # type: ignore[arg-type]

    def close_(fd: int) -> None:
        if fd == fake_fd:
            events.append("close-dir")
            return
        real_close(fd)

    def fsync_(fd: int) -> None:
        if fd == fake_fd:
            events.append("fsync-dir")
            return
        real_fsync(fd)

    def replace_(source: object, destination: object) -> None:
        events.append("rename")
        real_replace(source, destination)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "open", open_)
    monkeypatch.setattr(os, "close", close_)
    monkeypatch.setattr(os, "fsync", fsync_)
    monkeypatch.setattr(os, "replace", replace_)

    FileStorage(tmp_path / "n1.state").save(PersistentState(current_term=1, voted_for=None, log=()))

    assert events == ["rename", "open-dir", "fsync-dir", "close-dir"]


def test_a_directory_that_cannot_be_opened_does_not_fail_the_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(path: object, flags: int, *args: object, **kwargs: object) -> int:
        raise PermissionError("a directory cannot be opened for fsync here")

    monkeypatch.setattr(os, "open", refuse)
    path = tmp_path / "n1.state"

    FileStorage(path).save(PersistentState(current_term=1, voted_for=None, log=()))

    assert FileStorage(path).load().current_term == 1
