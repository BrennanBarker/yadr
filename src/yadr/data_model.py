from pydantic import BaseModel

class YadrConfig(BaseModel):
    redis_url: str = "redis://localhost:6379/0"
    rq_queue: str = "default"
    dag_file: str = "dag.yaml"

class YadrStep(BaseModel):
    name: str
    function: str
    args: list = []
    kwargs: dict = {}
    depends_on: list[str] = []
    queue: str = "default"
    parallel: bool = False

class YadrDag(BaseModel):
    steps: list[YadrStep]