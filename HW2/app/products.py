from decimal import Decimal

from sqlalchemy import func, select

from generated.apis.products_api_base import BaseProductsApi
from generated.models.product_page import ProductPage
from generated.models.product_response import ProductResponse

from app.auth import require_role
from app.db import Product, SessionLocal
from app.errors import ApiError


def to_response(p):
    return ProductResponse(
        id=p.id,
        name=p.name,
        description=p.description,
        price=float(p.price),
        stock=p.stock,
        category=p.category,
        status=p.status,
        seller_id=p.seller_id,
        created_at=p.created_at,
        updated_at=p.updated_at,
    )


def fill(p, data):
    p.name = data.name
    p.description = data.description
    p.price = Decimal(str(data.price))
    p.stock = data.stock
    p.category = data.category
    p.status = data.status.value


async def get_or_404(session, product_id):
    p = await session.get(Product, product_id)
    if not p:
        raise ApiError(404, "PRODUCT_NOT_FOUND", "Product not found")
    return p


async def get_for_change(session, product_id):
    user = require_role("SELLER", "ADMIN")
    p = await get_or_404(session, product_id)
    if user.role == "SELLER" and p.seller_id != user.id:
        raise ApiError(403, "ACCESS_DENIED", "Not your product")
    return p


class ProductsApi(BaseProductsApi):

    async def create_product(self, product_create):
        user = require_role("SELLER", "ADMIN")
        async with SessionLocal() as session:
            p = Product(seller_id=user.id)
            fill(p, product_create)
            session.add(p)
            await session.commit()
            await session.refresh(p)
            return to_response(p)

    async def get_product(self, id):
        async with SessionLocal() as session:
            return to_response(await get_or_404(session, id))

    async def list_products(self, page, size, status, category):
        async with SessionLocal() as session:
            query = select(Product)
            if status:
                query = query.where(Product.status == status.value)
            if category:
                query = query.where(Product.category == category)

            total = await session.scalar(select(func.count()).select_from(query.subquery()))
            rows = await session.scalars(query.order_by(Product.created_at).offset(page * size).limit(size))
            return ProductPage(items=[to_response(p) for p in rows], totalElements=total, page=page, size=size)

    async def update_product(self, id, product_update):
        async with SessionLocal() as session:
            p = await get_for_change(session, id)
            fill(p, product_update)
            await session.commit()
            await session.refresh(p)
            return to_response(p)

    async def delete_product(self, id):
        async with SessionLocal() as session:
            p = await get_for_change(session, id)
            p.status = "ARCHIVED"
            await session.commit()
            await session.refresh(p)
            return to_response(p)
