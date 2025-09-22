from pydantic import BaseModel
import yadr
from yadr.utils import load_yaml

class AddOneInput(BaseModel):
    x: int

class SumTwoInput(BaseModel):
    a: int
    b: int



def add_one(input: AddOneInput) -> int:
    return input.x + 1

def sum_two(input: SumTwoInput):
    return input.a + input.b


# dag = load_yaml("example.yaml")

# yadr.run_dag(dag)