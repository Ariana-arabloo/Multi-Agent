import pytest

from state import initialize
from graph import build_graph


# تست مقدار پیش‌فرض
def test_default_state(monkeypatch):

    monkeypatch.delenv("MAX_ITERATIONS", raising=False)

    state = initialize({"messages": []})

    print("\nDefault State:", state)

    assert state["iteration_count"] == 0
    assert state["max_iterations"] == 3


# تست تغییر مقدار از طریق متغیر محیطی
def test_custom_max_iterations(monkeypatch):

    monkeypatch.setenv("MAX_ITERATIONS", "5")

    state = initialize({"messages": []})

    print("\nCustom State:", state)

    assert state["iteration_count"] == 0
    assert state["max_iterations"] == 5


# تست تنظیم مقدار اختصاصی برای هر پروژه
def test_project_max_iterations(monkeypatch):

    monkeypatch.setenv("MAX_ITERATIONS", "5")

    state = initialize({
        "messages": [],
        "max_iterations": 10
    })

    print("\nProject State:", state)

    assert state["max_iterations"] == 10


# تست جلوگیری از مقدار نامعتبر
def test_invalid_max_iterations(monkeypatch):

    monkeypatch.setenv("MAX_ITERATIONS", "0")

    with pytest.raises(ValueError):
        initialize({"messages": []})


# تست مقداردهی اولیه در گراف واقعی
def test_graph_initialization(monkeypatch):

    monkeypatch.delenv("MAX_ITERATIONS", raising=False)

    graph = build_graph()

    events = graph.stream(
        {"messages": []},
        stream_mode="updates"
    )

    first_event = next(events)

    print("\nGraph Initialization:", first_event)

    assert first_event["initialize"]["iteration_count"] == 0
    assert first_event["initialize"]["max_iterations"] == 3