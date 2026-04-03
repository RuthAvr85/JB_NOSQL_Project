"""
Seed script — loads data into all databases.

Usage:
    uv run python -m scripts.seed

Prerequisites:
    Run scripts.migrate first to create database structures.

What to implement in seed():
    Phase 1: Load products.json + customers.json into Postgres and MongoDB
    Phase 2: Initialize Redis inventory counters from Postgres product stock
    Phase 3: Build Neo4j co-purchase graph from historical_orders.json

Seed data files are in the seed_data/ directory.
"""

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

SEED_DIR = Path(__file__).parent.parent / "seed_data"

import json
from sqlalchemy.orm import sessionmaker
from ecommerce_pipeline.postgres_models import Products, Customers

def seed(engine, mongo_db, redis_client=None, neo4j_driver=None):
    """Load seed data into all databases.

    Add your seeding logic here incrementally as you progress through phases.

    Args:
        engine: SQLAlchemy engine connected to Postgres
        mongo_db: pymongo Database instance
        redis_client: redis.Redis instance or None (Phase 2+)
        neo4j_driver: neo4j.Driver instance or None (Phase 3)

    Tip: Use json.load() to read the files in seed_data/:
        products = json.load(open(SEED_DIR / "products.json"))
        customers = json.load(open(SEED_DIR / "customers.json"))
        historical_orders = json.load(open(SEED_DIR / "historical_orders.json"))
    """
    # pass  # TODO: Phase 1 — load products and customers into Postgres + MongoDB

    # Load into Postgres and MongoDB
    Session = sessionmaker(bind=engine)
    session = Session()

    with open(SEED_DIR / "products.json") as f:
        products_data = json.load(f)

    mongo_results = mongo_db.product_catalog.insert_many(products_data)
    mongo_ids = mongo_results.inserted_ids

    for product_dict, mongo_id in zip(products_data, mongo_ids):
        product = Products(
            product_id=product_dict['id'],
            product_name=product_dict['name'],
            category=product_dict['category'],
            unit_price=product_dict['price'],
            stock_quantity=product_dict['stock_quantity'],
            mongo_product_id=str(mongo_id)
        )
        session.add(product)


    with open(SEED_DIR / "customers.json") as ff:
        customers_data = json.load(ff)

    for customer_dict in customers_data:
        customer = Customers(
            id=customer_dict['id'],
            name=customer_dict['name'],
            email=customer_dict['email']
        )
        session.add(customer)

    # with open(SEED_DIR / "historical_orders.json") as fff:
    #     orders_data = json.load(fff)

    # product_price_map = {p['id']: p['price'] for p in products_data}

    # for order_dict in orders_data:
    #     total_amount = 0
    #     for product_id in order_dict["product_ids"]:
    #         price = product_price_map[product_id]
    #         total_amount += price

    #     order = Orders(
    #         order_id=order_dict['order_id'],
    #         customer_id=order_dict['customer_id'],
    #         total_amount=total_amount,
    #         created_at=order_dict['created_at'],
    #         snapshot_id="placeholder"
    #     )
    #     session.add(order)
    #     session.flush() 

    #     for product_id in order_dict["product_ids"]:
    #         price = product_price_map[product_id]
    #         order_item = OrderItems(
    #             order_id=order_dict['order_id'],
    #             product_id=product_id,
    #             quantity=1,
    #             price_at_purchase=price
    #         )
    #         session.add(order_item)

    session.commit()
    session.close()

    # from sqlalchemy import text
    # with engine.connect() as conn:
    #     conn.execute(text("SELECT setval('orders_order_id_seq', (SELECT MAX(order_id) FROM orders))"))
    #     conn.commit()

    # phase2
    if redis_client is not None:
        Session = sessionmaker(bind=engine)
        session = Session()
        try:
            all_products = session.query(Products).all()
            for product in all_products:
                key = f"inventory:{product.product_id}"
                redis_client.set(key, str(product.stock_quantity))
        finally:
            session.close()

    # phase 3
    if neo4j_driver is not None:
        with open(SEED_DIR / "historical_orders.json") as fff:
            orders_data = json.load(fff)

        from itertools import combinations
        for order_dict in orders_data:
            for product_id_1, product_id_2 in combinations(set(order_dict["product_ids"]),2):                      
                with neo4j_driver.session() as session:
                    session.run(
                        """
                        MERGE (a:Product {id: $product_id_1})
                        MERGE (b:Product {id: $product_id_2})
                        MERGE (a)-[r:BOUGHT_TOGETHER]-(b)
                        ON CREATE SET r.weight = 1
                        ON MATCH SET r.weight = r.weight + 1
                        """,
                        product_id_1=product_id_1,
                        product_id_2=product_id_2,
                    )

# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def _pg_url() -> str:
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "ecommerce")
    user = os.environ.get("POSTGRES_USER", "postgres")
    pwd = os.environ.get("POSTGRES_PASSWORD", "postgres")
    return f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"


def _mongo_db():
    from pymongo import MongoClient

    host = os.environ.get("MONGO_HOST", "localhost")
    port = int(os.environ.get("MONGO_PORT", "27017"))
    db = os.environ.get("MONGO_DB", "ecommerce")
    return MongoClient(host, port)[db]


def _redis_client():
    host = os.environ.get("REDIS_HOST")
    if not host:
        return None
    import redis

    port = int(os.environ.get("REDIS_PORT", "6379"))
    return redis.Redis(host=host, port=port, decode_responses=True)


def _neo4j_driver():
    host = os.environ.get("NEO4J_HOST")
    pwd = os.environ.get("NEO4J_PASSWORD")
    if not host or not pwd:
        return None
    from neo4j import GraphDatabase

    port = os.environ.get("NEO4J_BOLT_PORT", "7687")
    user = os.environ.get("NEO4J_USER", "neo4j")
    return GraphDatabase.driver(f"bolt://{host}:{port}", auth=(user, pwd))


def main():
    from sqlalchemy import create_engine

    engine = create_engine(_pg_url(), echo=False)
    mongo_db = _mongo_db()
    redis_client = _redis_client()
    neo4j_driver = _neo4j_driver()

    print("Seeding databases...")
    seed(engine, mongo_db, redis_client, neo4j_driver)
    print("Seeding complete.")

    if neo4j_driver:
        neo4j_driver.close()
    engine.dispose()


if __name__ == "__main__":
    main()
