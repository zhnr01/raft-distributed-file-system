from conftest import Cluster


def _follower_name(cluster: Cluster) -> str:
    leader = cluster.leader().node_id
    return next(name for name in cluster.names if name != leader)


def test_a_crashed_raft_node_stops_campaigning() -> None:
    cluster = Cluster(seed=3)
    cluster.run(200)
    doomed = _follower_name(cluster)
    cluster.crash(doomed)
    term_at_crash = cluster.nodes[doomed].current_term
    role_at_crash = cluster.nodes[doomed].role

    cluster.run(500)

    assert cluster.nodes[doomed].current_term == term_at_crash
    assert cluster.nodes[doomed].role is role_at_crash


def test_a_restarted_raft_node_leaves_no_ghost_behind() -> None:
    cluster = Cluster(seed=4417)
    cluster.run(200)
    doomed = _follower_name(cluster)
    ghost = cluster.nodes[doomed]
    cluster.crash(doomed)
    term_at_crash = ghost.current_term

    cluster.restart(doomed)

    assert cluster.nodes[doomed] is not ghost
    cluster.run(500)
    assert ghost.current_term == term_at_crash


def test_restarting_a_running_cluster_node_is_refused() -> None:
    cluster = Cluster(seed=1)
    cluster.run(200)

    try:
        cluster.restart(cluster.names[0])
    except ValueError as error:
        assert "crash" in str(error)
    else:
        raise AssertionError("restarting a running node must be refused")
