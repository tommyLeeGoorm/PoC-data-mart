import os

from pymongo import MongoClient
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine


def get_mongo_client() -> MongoClient:
    return MongoClient(os.environ["MONGO_URI"])


def get_pg_engine() -> Engine:
    return create_engine(os.environ["POSTGRES_DSN"], future=True)
