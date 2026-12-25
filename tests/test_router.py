import router


def test_max_iterations_stops_graph():
    mock_state = {
        "is_approved": False,
        "iteration_count": 3
    }

    result = router.tester_router(mock_state)

    assert result == "human_mediation"