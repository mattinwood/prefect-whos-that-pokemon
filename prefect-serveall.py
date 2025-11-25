from prefect import serve
from flows.hello_world import hello_world_flow
from flows.whosthatpokemon import whosthatpokemon

if __name__ == "__main__":
    flows = []

    flows.append(hello_world_flow.to_deployment(name='My First Deployment'))
    flows.append(whosthatpokemon.to_deployment(name="Who's that Pokemon?"))

    serve(*flows)
