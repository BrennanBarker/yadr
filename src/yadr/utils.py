import yaml
import importlib

def load_yaml(path):
    with open(path, 'r') as f:
        return yaml.safe_load(f)

def import_func(func_path):
    module_path, func_name = func_path.rsplit('.', 1)
    module = importlib.import_module(module_path)
    return getattr(module, func_name)