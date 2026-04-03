"""
SQLAlchemy ORM models.

Define your database tables here using the SQLAlchemy 2.0 declarative API.
Every class you define here that inherits from Base will become a table
when `Base.metadata.create_all(engine)` is called at startup.

Useful imports are already provided below. Add more as needed.

Documentation:
    https://docs.sqlalchemy.org/en/20/orm/declarative_tables.html
"""

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Integer, Numeric, String, Text, Column, Float
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from sqlalchemy.sql import func
from datetime import datetime, timezone

class Base(DeclarativeBase):
    pass

class Customers(Base):
    __tablename__ = "customers"

    id = mapped_column(Integer, primary_key=True)
    name = mapped_column(String, nullable=False)
    email = mapped_column(String, unique=True, nullable=False)

class Products(Base):
    __tablename__ = "products"

    product_id = mapped_column(Integer, primary_key=True)
    product_name = mapped_column(String, nullable=False)
    category = mapped_column(String, nullable=False)
    unit_price = mapped_column(Float, nullable=False)
    stock_quantity = mapped_column(Integer, nullable=False, default=0)
    # MongoDB product_id reference for category-specific fields
    mongo_product_id = mapped_column(String, nullable=False)

class Orders(Base):
    __tablename__ = "orders"

    order_id = mapped_column(Integer, primary_key=True)
    customer_id = mapped_column(Integer, ForeignKey("customers.id"), nullable=False)
    total_amount = mapped_column(Float, nullable=False)
    status = mapped_column(String, default="completed")
    created_at = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    # MongoDB order_snapshot_id reference
    snapshot_id = mapped_column(String, nullable=False)

class OrderItems(Base):
    __tablename__ = "order_items"
    
    id = mapped_column(Integer, primary_key=True)
    order_id = mapped_column(Integer, ForeignKey("orders.order_id"), nullable=False)
    product_id = mapped_column(Integer, ForeignKey("products.product_id"), nullable=False)
    quantity = mapped_column(Integer, nullable=False)
    price_at_purchase = mapped_column(Float, nullable=False)



