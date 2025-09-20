from rq import Queue
from redis import Redis
import sys  

from yadr.utils import load_yaml, import_func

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
        args = step.get('args', [])
        kwargs = step.get('kwargs', {})
        dependencies = step.get('depends_on', [])
        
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
                job = q.enqueue(func, *args, **kwargs, depends_on=dep)
                parallel_jobs.append(job)
            jobs[name] = parallel_jobs
        else:
            job = q.enqueue(func, *args, **kwargs, depends_on=job_dependencies)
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