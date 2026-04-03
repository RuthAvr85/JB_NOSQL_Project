"""
DBAccess — the data access layer.

This is one of the files you implement. The web API is already wired up;
every route calls one method on this class. Your job is to replace each
`raise NotImplementedError(...)` with a real implementation.

Work through the phases in order. Read the corresponding lesson file before
starting each phase.

You also implement scripts/migrate.py and scripts/seed.py alongside this file.
"""

from __future__ import annotations

import json
import logging
from itertools import combinations
from typing import TYPE_CHECKING
from ecommerce_pipeline.models.responses import (
        CategoryRevenueResponse,
        OrderCustomerEmbed,
        OrderItemResponse,
        OrderResponse,
        OrderSnapshotResponse,
        ProductResponse,
        RecommendationResponse,
    )
from ecommerce_pipeline.postgres_models import Customers, Products, Orders, OrderItems
from sqlalchemy.sql import func

if TYPE_CHECKING:
    import neo4j
    import redis as redis_lib
    from pymongo.database import Database as MongoDatabase
    from sqlalchemy.orm import sessionmaker

    from ecommerce_pipeline.models.requests import OrderItemRequest
    from ecommerce_pipeline.models.responses import (
        CategoryRevenueResponse,
        OrderCustomerEmbed,
        OrderItemResponse,
        OrderResponse,
        OrderSnapshotResponse,
        ProductResponse,
        RecommendationResponse,
    )

logger = logging.getLogger(__name__)


class DBAccess:
    def __init__(
        self,
        pg_session_factory: sessionmaker,
        mongo_db: MongoDatabase,
        redis_client: redis_lib.Redis | None = None,
        neo4j_driver: neo4j.Driver | None = None,
    ) -> None:
        self._pg_session_factory = pg_session_factory
        self._mongo_db = mongo_db
        self._redis = redis_client
        self._neo4j = neo4j_driver

    # ── Phase 1 ───────────────────────────────────────────────────────────────

    def create_order(self, customer_id: int, items: list[OrderItemRequest]) -> OrderResponse:
        """Place an order atomically.

        See OrderItemRequest in models/requests.py for the input shape.
        See OrderResponse in models/responses.py for the return shape.

        Raises ValueError if any product has insufficient stock. When that
        happens, no data is modified in any database.

        After the order is persisted transactionally, a denormalized snapshot
        is saved for read access, and downstream counters and graph edges are
        updated (best-effort, does not roll back the order on failure).
        """

        session = self._pg_session_factory()
        try:
            customer = session.get(Customers, customer_id)
            if not customer:
                raise ValueError("Customer not found")

            total_amount = 0
            order_items = []
            product_names = {}
            for item in items:
                product = session.get(Products, item.product_id)
                if not product or product.stock_quantity < item.quantity:
                    raise ValueError("Insufficient stock")
                product_names[product.product_id] = product.product_name
                total_amount += product.unit_price * item.quantity
                product.stock_quantity -= item.quantity
                order_items.append(OrderItems(
                    product_id=product.product_id,
                    quantity=item.quantity,
                    price_at_purchase=product.unit_price
                ))
            
            order = Orders(customer_id=customer_id, total_amount=total_amount,snapshot_id="placeholder")
            session.add(order)
            session.flush()  

            for oi in order_items:
                oi.order_id = order.order_id
                session.add(oi)

            session.commit()

            r = self._redis

            if r is not None:
                for item in items:
                    key = f"inventory:{item.product_id}"
                    r.decr(key, amount=int(item.quantity))

            customer_embed = OrderCustomerEmbed(id=customer.id,name=customer.name,email=customer.email)
            item_responses = [OrderItemResponse(product_id=oi.product_id,product_name=product_names[oi.product_id],quantity=oi.quantity,unit_price=oi.price_at_purchase) for oi in order_items]

            snapshot_id = self.save_order_snapshot(order.order_id, customer_embed, item_responses, total_amount, order.status, order.created_at.isoformat())
            order.snapshot_id = snapshot_id
            session.commit()

            if self._neo4j is not None:
                product_ids = sorted({oi.product_id for oi in order_items})

                if len(product_ids) >= 2:
                    with self._neo4j.session() as neo4j_session:
                        for product_id_1, product_id_2 in combinations(product_ids, 2):
                            neo4j_session.run(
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

            return OrderResponse(order_id=order.order_id,customer_id=customer_embed.id,status=order.status,total_amount=total_amount,created_at= order.created_at.isoformat(),items=item_responses)

        finally:
            session.close()

        # raise NotImplementedError("Phase 1: implement create_order")

    def get_product(self, product_id: int) -> ProductResponse | None:
        """Fetch a product by its integer ID.

        See ProductResponse in models/responses.py for the return shape.
        Returns None if not found.
        """

        key = f"product:{product_id}"
        r = self._redis

        if r is not None:            
            cached = r.get(key)
            if cached:
                return ProductResponse(**json.loads(cached))

        doc = self._mongo_db.product_catalog.find_one({"id": product_id})

        if doc is None:
            return None

        doc.pop("_id", None)

        result = ProductResponse(**doc)

        if r is not None:
            r.set(key, result.model_dump_json(), ex=300)

        return result

        # raise NotImplementedError("Phase 1: implement get_product")

    def search_products(
        self,
        category: str | None = None,
        q: str | None = None,
    ) -> list[ProductResponse]:
        """Search the product catalog with optional filters.

        category: exact match on the category field
        q: case-insensitive substring match on the product name
        Both filters are ANDed together. Returns all products if both are None.
        """  
        
        query = {}
        if category is not None:
            query["category"] = category
        if q is not None:
            query["name"] = {"$regex": q, "$options": "i"}

        docs = list(self._mongo_db.product_catalog.find(query))

        results = []
        for doc in docs:
            doc.pop("_id", None)
            results.append(ProductResponse(**doc))
        return results

        # raise NotImplementedError("Phase 1: implement search_products")

    def save_order_snapshot(
        self,
        order_id: int,
        customer: OrderCustomerEmbed,
        items: list[OrderItemResponse],
        total_amount: float,
        status: str,
        created_at: str,
    ) -> str:
        """Save a denormalized order snapshot for fast read access.

        See OrderCustomerEmbed and OrderItemResponse in models/responses.py
        for the input shapes.

        Embeds all customer and product details as they existed at the time
        of the order, so the snapshot remains accurate even if prices or
        names change later.

        Returns a string identifier for the saved document.

        Called internally by create_order after the transactional write
        commits. Not called directly by routes.
        """

        snapshot = {
                "order_id": order_id,
                "customer": customer.model_dump(),
                "items": list(item.model_dump() for item in items),
                "total_amount": total_amount,
                "status": status,
                "created_at": created_at,
            }

        doc = self._mongo_db.order_snapshots.insert_one(snapshot)
        snapshot_id = doc.inserted_id
        return str(snapshot_id)

        # raise NotImplementedError("Phase 1: implement save_order_snapshot")

    def get_order(self, order_id: int) -> OrderSnapshotResponse | None:
        """Fetch a single order snapshot by order_id.

        See OrderSnapshotResponse in models/responses.py for the return shape.
        Returns None if not found.
        """

        snapshot = self._mongo_db.order_snapshots.find_one({"order_id": order_id})
        if snapshot is None:
            return None
        snapshot.pop("_id", None)
        return OrderSnapshotResponse(**snapshot)

        # raise NotImplementedError("Phase 1: implement get_order")

    def get_order_history(self, customer_id: int) -> list[OrderSnapshotResponse]:
        """Fetch all order snapshots for a customer, sorted by created_at descending.

        Returns an empty list if the customer has no orders.
        """

        docs = list(self._mongo_db.order_snapshots.find({"customer.id": customer_id}).sort("created_at", -1))

        results = []
        for doc in docs:
            doc.pop("_id", None)
            results.append(OrderSnapshotResponse(**doc))
        return results

        # raise NotImplementedError("Phase 1: implement get_order_history")

    def revenue_by_category(self) -> list[CategoryRevenueResponse]:
        """Compute total revenue per product category, sorted by total_revenue descending.

        See CategoryRevenueResponse in models/responses.py for the return shape.
        """
    
        session = self._pg_session_factory()
        revenue_expr = func.sum(OrderItems.quantity * OrderItems.price_at_purchase)

        try:
            rows = (
                session.query(
                    Products.category,
                    revenue_expr.label("total_revenue"),
                )
                .join(OrderItems, Products.product_id == OrderItems.product_id)
                .group_by(Products.category)
                .order_by(revenue_expr.desc())
                .all()
            )

            return [
                CategoryRevenueResponse(
                    category=row.category,
                    total_revenue=float(row.total_revenue or 0),
                )
                for row in rows
            ]
        finally:
            session.close()

        # raise NotImplementedError("Phase 1: implement revenue_by_category")

    # ── Phase 2 ───────────────────────────────────────────────────────────────
    #
    # In this phase you also need to:
    #   - Update create_order to DECR Redis inventory counters after the
    #     Postgres transaction succeeds.
    #   - Optionally, add a fast pre-check: before starting the Postgres
    #     transaction, check the Redis counter. If it shows insufficient
    #     stock, fail fast without hitting Postgres.
    #   - Update scripts/seed.py to initialize inventory counters in Redis.
    #   - Add cache-aside logic to get_product (check Redis first, populate
    #     on miss with a 300-second TTL).

    def invalidate_product_cache(self, product_id: int) -> None:
        """Remove a product's cached entry.

        Call this after updating a product's data so the next read fetches
        fresh data from the primary store. No-op if no entry exists.
        """

        key = f"product:{product_id}"
        r = self._redis
        
        if r is not None:  
            if r.exists(key):
                r.delete(key)

        #raise NotImplementedError("Phase 2: implement invalidate_product_cache")

    def record_product_view(self, customer_id: int, product_id: int) -> None:
        """Record that a customer viewed a product.

        Maintains a bounded, ordered list of the customer's most recently
        viewed products (most recent first, capped at 10 entries).
        """

        key = f"recently_viewed:{customer_id}"
        r = self._redis

        if r is None:
            return
        r.lpush(key, str(product_id))
        r.ltrim(key, 0, 9)

        #raise NotImplementedError("Phase 2: implement record_product_view")

    def get_recently_viewed(self, customer_id: int) -> list[int]:
        """Return up to 10 recently viewed product IDs for a customer.

        Returns IDs as integers, most recently viewed first.
        Returns an empty list if no views have been recorded.
        """

        key = f"recently_viewed:{customer_id}"
        r = self._redis

        if r is None:
            return []
        return [int(x) for x in r.lrange(key, 0, 9)]

        #raise NotImplementedError("Phase 2: implement get_recently_viewed")

    # ── Phase 3 ───────────────────────────────────────────────────────────────
    #
    # In this phase you also need to:
    #   - Update create_order to MERGE co-purchase edges in Neo4j for every
    #     pair of products in the order, incrementing the edge weight.
    #   - Update scripts/migrate.py to create Neo4j constraints.
    #   - Update scripts/seed.py to build the co-purchase graph from
    #     seed_data/historical_orders.json.

    def get_recommendations(self, product_id: int, limit: int = 5) -> list[RecommendationResponse]:
        """Return product recommendations based on co-purchase patterns.

        See RecommendationResponse in models/responses.py for the return shape.
        Sorted by score descending. Returns an empty list if no co-purchase relationships exist.
        """
        if self._neo4j is None:
                return []

        with self._neo4j.session() as session:
            rows = session.run("""
                MATCH (p:Product {id: $product_id})-[r:BOUGHT_TOGETHER]-(other:Product)
                RETURN other.id AS node_id, sum(coalesce(r.weight,0)) AS total_weight
                ORDER BY total_weight DESC
                LIMIT $limit
                """,limit = limit,product_id = product_id).data()
        
        if not rows:
            return []

        ids = [row["node_id"] for row in rows]
        docs = self._mongo_db.product_catalog.find({"id": {"$in": ids}})
        name_by_id = {doc["id"]: doc["name"] for doc in docs}
            
        return [
            RecommendationResponse(
            product_id = row["node_id"],
            name = name_by_id.get(row["node_id"], ""),
            score = int(row["total_weight"]),
            )
            for row in rows]

        # raise NotImplementedError("Phase 3: implement get_recommendations")
