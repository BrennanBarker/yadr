import pytest
from redis import Redis
from rq import Queue
import fakeredis
from yadr import run_dag

# simple functions for testing
def add_one(x):
    return x + 1

def sum_two(a, b):
    return a + b

def test_serial_dag(monkeypatch):
    # patch Redis to use fakeredis
    fake_redis = fakeredis.FakeStrictRedis()
    monkeypatch.setattr("yadr.yadr.Redis.from_url", lambda url: fake_redis)

    dag = {
        "steps": [
            {"name": "step1", "function": "test_yadr.add_one", "args": [1]},
            {"name": "step2", "function": "test_yadr.sum_two", "args": [2, 3], "depends_on": ["step1"]}
        ]
    }

    # monkeypatch load_yaml to return our dict
    monkeypatch.setattr("yadr.utils.load_yaml", lambda path: dag)

    jobs = run_dag("dummy.yaml")

    # all jobs should be enqueued
    assert "step1" in jobs
    assert "step2" in jobs

    # step2 depends on step1
    step1_job = jobs["step1"]
    step2_job = jobs["step2"]
    assert step2_job.depends_on == [step1_job]


def test_parallel_dag(monkeypatch):
    fake_redis = fakeredis.FakeStrictRedis()
    monkeypatch.setattr("yadr.yadr.Redis.from_url", lambda url: fake_redis)

    dag = {
        "steps": [
            {
                "name": "step1",
                "function": "test_yadr.add_one",
                "args": [1, 2, 3],
                "parallel": True
            },
            {
                "name": "step2",
                "function": "test_yadr.sum_two",
                "args": [10, 20],
                "depends_on": ["step1"]
            }
        ]
    }

    monkeypatch.setattr("yadr.utils.load_yaml", lambda path: dag)

    jobs = run_dag(dag)

    # step1 should produce a list of jobs
    step1_jobs = jobs["step1"]
    assert isinstance(step1_jobs, list)
    assert len(step1_jobs) == 0

    # step2 depends on all step1 jobs
    step2_job = jobs["step2"]
    assert step2_job.depends_on == step1_jobs

