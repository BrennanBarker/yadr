from rq import Queue, get_current_job
from rq.job import Job
from redis import Redis
import inspect
import sys  

from typing import Callable

from pydantic import BaseModel

from yadr.utils import load_yaml, import_func

import rq

def run_dag(dag, default_queue_name='default', redis_url='redis://localhost:6379/0'):
    # dag = load_yaml(yaml_path)
    steps = dag['steps']
    redis_conn = Redis.from_url(redis_url)
    queues = {}
    jobs = {}

    for step in steps:
        name = step['name']
        queue_name = step.get('queue', default_queue_name)
        if queue_name not in queues:
            queues[queue_name] = Queue(queue_name, connection=redis_conn)
        q = queues[queue_name]
        func = import_func(step['function'])
        params = step.get('params', {})
        dependencies = step.get('depends_on', [])

        # THIS NEEDS TO BE FIXED TO HANDLE PARALLEL STEPS... OR DOES IT?
        def wrap_func(func: Callable):
            sig = inspect.signature(func)
            params = list(sig.parameters.values())

            if len(params) != 1:
                raise ValueError(f"{func.__name__} must take exactly one parameter (a Pydantic model)")
            param = params[0]
            if param.annotation is inspect.Parameter.empty:
                raise ValueError(f"{func.__name__} must annotate its parameter with a Pydantic model type")
            if not issubclass(param.annotation, BaseModel):
                raise ValueError(f"{func.__name__} parameter must be a Pydantic BaseModel, got {param.annotation}")
            
            model_cls = param.annotation

            def wrapped(**params):
                job = get_current_job()
                redis_conn = job.connection

                # Gather dependency results
                dep_results = {}
                for dep_id in job._dependency_ids:
                    dep_job = Job.fetch(dep_id, connection=redis_conn)
                    result = dep_job.result
                    if isinstance(result, dict):
                        dep_results.update(result)
                    elif isinstance(result, BaseModel):
                        dep_results.update(result.model_dump())
                    elif result is None:
                        continue
                    else:
                        raise TypeError(
                            f"Dependency {dep_id} result must be dict, BaseModel, or None. Got {type(result)}"
                        )

                # Merge order: dep_results < params
                merged = {**dep_results, **params}

                # Construct input model
                model_input = model_cls(**merged)
                return func(model_input)

            return wrapped
        
        wrapped_func = wrap_func(func)

        
        job_dependencies = []
        for d in dependencies:
            dep = jobs.get(d)
            if isinstance(dep, list):
                job_dependencies.extend(dep)
            elif dep:
                job_dependencies.append(dep)
        

        if step.get('parallel'):
            parallel_jobs = []
            for dep in job_dependencies:
                job = q.enqueue(wrapped_func, depends_on=dep)
                parallel_jobs.append(job)
            jobs[name] = parallel_jobs
        else:
            job = q.enqueue(wrapped_func, depends_on=job_dependencies)
            jobs[name] = job

    return jobs

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage: python yadr.py <dag.yaml>")
        sys.exit(1)
    jobs = run_dag(sys.argv[1])
    print("Queued jobs:")
    for name, job in jobs.items():
        if isinstance(job, list):
            print(f"{name}: {[j.id for j in job]}")
        else:
            print(f"{name}: {job.id}")