"""Concept: least privilege. The workers never check a login, so they don't get the key that signs logins."""
import os
import subprocess
import sys
import pytest

@pytest.mark.parametrize("module", ["outbox", "kafka_fanout_consumer", "channel_fanout", "offline_push_consumer", "monitor"])
def test_a_worker_starts_without_the_secret_key(module):
    environment = {name: value for name, value in os.environ.items() if name != "SECRET_KEY"}
    done = subprocess.run([sys.executable, "-c", f"import app.{module}"], env=environment, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
