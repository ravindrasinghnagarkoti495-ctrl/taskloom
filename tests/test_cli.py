import json
import sys
import textwrap

import pytest

from taskloom import cli


@pytest.fixture
def app_module(tmp_path, monkeypatch, client):
    (tmp_path / "cli_tasks.py").write_text(
        textwrap.dedent("""
        from taskloom import Taskloom
        app = Taskloom()

        @app.task
        def add(x, y):
            return x + y
    """)
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    module = __import__("cli_tasks")
    # Point the module's app at the test Redis instead of localhost.
    module.app.broker.__init__(client)
    yield module
    sys.modules.pop("cli_tasks", None)


def test_load_app(app_module):
    assert cli.load_app("cli_tasks:app") is app_module.app
    assert cli.load_app("cli_tasks") is app_module.app


def test_worker_and_stats_commands(app_module, capsys):
    result = app_module.add.delay(1, 2)

    cli.main(["stats", "cli_tasks:app"])
    assert json.loads(capsys.readouterr().out)["default"]["ready"] == 1

    cli.main(["worker", "cli_tasks:app", "--burst", "-c", "1"])
    assert result.get(timeout=1) == 3
