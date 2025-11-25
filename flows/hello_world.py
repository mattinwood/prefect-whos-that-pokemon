from prefect import flow, task
from datetime import datetime


@task
def say_hello(name: str) -> str:
    """A simple task that says hello"""
    message = f"Hello, {name}! The time is {datetime.now()}"
    print(message)
    return message


@task
def say_goodbye(name: str) -> str:
    """A simple task that says goodbye"""
    message = f"Goodbye, {name}!"
    print(message)
    return message


@flow(name="hello-world-flow", log_prints=True)
def hello_world_flow(name: str = "World"):
    """A simple flow that greets someone"""
    # Tasks run in order
    hello_message = say_hello(name)
    goodbye_message = say_goodbye(name)

    return {"hello": hello_message, "goodbye": goodbye_message}
