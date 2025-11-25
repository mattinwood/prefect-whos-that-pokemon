import requests
from random import randint
from prefect import flow, task
from prefect.artifacts import create_image_artifact
from prefect.logging import get_run_logger

@task
def get_pokemon_max_id():
    logger = get_run_logger()
    r = requests.get('https://pokeapi.co/api/v2/pokemon/')
    if r.status_code != 200:
        logger.error(f"Error getting pokemon {search}: {r['detail']}")
        raise ConnectionError("Failed to successfully pull the max index value")
    return r.json()['count']
@task
def get_random_pokemon(search):
    logger = get_run_logger()
    logger.info(f"Getting pokemon {search}")
    r = requests.get(f'https://pokeapi.co/api/v2/pokemon/{search}')
    if r.status_code != 200:
        logger.error(f"Error getting pokemon {search}: {r['detail']}")
        raise ConnectionError("Failed to successfully guess that Pokemon")
    return r.json()

@task
def its_artifact(r):
    logger = get_run_logger()
    image_url = r['sprites']['front_default']
    logger.info(f"Using Pokemon image from: {image_url}")
    create_image_artifact(image_url, description=f"It's {r['name'].title()}!")
    return image_url

@flow(name="whosthatpokemon")
def whosthatpokemon(search: str=''):
    logger = get_run_logger()
    if search == '':
        logger.info(f"No parameter set, randomly selecting a pokemon by index")
        n = get_pokemon_max_id()
        logger.info(f"Max pokemon index is {n}")
        search = randint(1, n)
        logger.info(f"Random pokemon index is {search}")
    p = get_random_pokemon(search)
    its_artifact(p)
