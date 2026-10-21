import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import delete, select

from generated.apis.orders_api_base import BaseOrdersApi
from generated.models.order_item_response import OrderItemResponse
from generated.models.order_response import OrderResponse

from app.auth import require_role
from app.db import Order, OrderItem, Product, PromoCode, SessionLocal, User, UserOperation
from app.errors import ApiError

ORDER_LIMIT_MINUTES = int(os.environ.get("ORDER_LIMIT_MINUTES", "1"))


async def check_rate_limit(session, user_id, operation_type):
    last = await session.scalar(
        select(UserOperation.created_at)
        .where(UserOperation.user_id == user_id, UserOperation.operation_type == operation_type)
        .order_by(UserOperation.created_at.desc())
        .limit(1)
    )
    if last and datetime.now(timezone.utc) - last < timedelta(minutes=ORDER_LIMIT_MINUTES):
        raise ApiError(429, "ORDER_LIMIT_EXCEEDED", "Too many requests, try later")


async def reserve_items(session, items):
    requested = {}
    for item in items:
        requested[item.product_id] = requested.get(item.product_id, 0) + item.quantity

    rows = await session.scalars(
        select(Product).where(Product.id.in_(requested)).order_by(Product.id).with_for_update()
    )
    products = {p.id: p for p in rows}

    for product_id in requested:
        if product_id not in products:
            raise ApiError(404, "PRODUCT_NOT_FOUND", f"Product {product_id} not found")
        if products[product_id].status != "ACTIVE":
            raise ApiError(409, "PRODUCT_INACTIVE", f"Product {product_id} is not active")

    shortage = []
    for product_id, qty in requested.items():
        if products[product_id].stock < qty:
            shortage.append({"product_id": str(product_id), "requested": qty, "available": products[product_id].stock})
    if shortage:
        raise ApiError(409, "INSUFFICIENT_STOCK", "Not enough stock", {"items": shortage})

    order_items = []
    for product_id, qty in requested.items():
        products[product_id].stock -= qty
        order_items.append(OrderItem(product_id=product_id, quantity=qty, price_at_order=products[product_id].price))
    return order_items


async def return_stock(session, order):
    items = list(await session.scalars(select(OrderItem).where(OrderItem.order_id == order.id)))
    ids = [i.product_id for i in items]
    rows = await session.scalars(select(Product).where(Product.id.in_(ids)).order_by(Product.id).with_for_update())
    products = {p.id: p for p in rows}
    for item in items:
        products[item.product_id].stock += item.quantity


def promo_is_active(promo):
    now = datetime.now(timezone.utc)
    return promo.active and promo.valid_from <= now <= promo.valid_until


def calc_discount(promo, total):
    if promo.discount_type == "PERCENTAGE":
        if promo.discount_value > 70:
            return None
        return round(total * promo.discount_value / 100, 2)
    return min(promo.discount_value, total)


async def get_order_for_user(session, order_id, user, lock=False):
    order = await session.get(Order, order_id, with_for_update=lock)
    if not order:
        raise ApiError(404, "ORDER_NOT_FOUND", "Order not found")
    if user.role == "USER" and order.user_id != user.id:
        raise ApiError(403, "ORDER_OWNERSHIP_VIOLATION", "Order belongs to another user")
    return order


async def to_response(session, order):
    items = await session.scalars(select(OrderItem).where(OrderItem.order_id == order.id))
    promo = await session.get(PromoCode, order.promo_code_id) if order.promo_code_id else None
    return OrderResponse(
        id=order.id,
        user_id=order.user_id,
        status=order.status,
        items=[OrderItemResponse(product_id=i.product_id, quantity=i.quantity, price_at_order=float(i.price_at_order)) for i in items],
        promo_code=promo.code if promo else None,
        total_amount=float(order.total_amount),
        discount_amount=float(order.discount_amount),
        created_at=order.created_at,
        updated_at=order.updated_at,
    )


class OrdersApi(BaseOrdersApi):

    async def create_order(self, order_create):
        user = require_role("USER", "ADMIN")
        async with SessionLocal() as session:
            await session.execute(select(User.id).where(User.id == user.id).with_for_update())

            await check_rate_limit(session, user.id, "CREATE_ORDER")

            active = await session.scalar(
                select(Order.id).where(Order.user_id == user.id, Order.status.in_(["CREATED", "PAYMENT_PENDING"]))
            )
            if active:
                raise ApiError(409, "ORDER_HAS_ACTIVE", "User already has an active order")

            items = await reserve_items(session, order_create.items)

            total = sum(i.price_at_order * i.quantity for i in items)
            discount = Decimal(0)
            promo_id = None
            if order_create.promo_code:
                promo = await session.scalar(
                    select(PromoCode).where(PromoCode.code == order_create.promo_code).with_for_update()
                )
                if not promo or not promo_is_active(promo) or promo.current_uses >= promo.max_uses:
                    raise ApiError(422, "PROMO_CODE_INVALID", "Promo code is invalid")
                if total < promo.min_order_amount:
                    raise ApiError(422, "PROMO_CODE_MIN_AMOUNT", f"Min order amount is {promo.min_order_amount}")
                d = calc_discount(promo, total)
                if d is not None:
                    discount = d
                    promo_id = promo.id
                    promo.current_uses += 1

            order = Order(user_id=user.id, status="CREATED", promo_code_id=promo_id,
                          total_amount=total - discount, discount_amount=discount)
            session.add(order)
            await session.flush()
            for item in items:
                item.order_id = order.id
            session.add_all(items)
            session.add(UserOperation(user_id=user.id, operation_type="CREATE_ORDER"))
            await session.commit()

            await session.refresh(order)
            return await to_response(session, order)

    async def get_order(self, id):
        user = require_role("USER", "ADMIN")
        async with SessionLocal() as session:
            order = await get_order_for_user(session, id, user)
            return await to_response(session, order)

    async def update_order(self, id, order_update):
        user = require_role("USER", "ADMIN")
        async with SessionLocal() as session:
            await session.execute(select(User.id).where(User.id == user.id).with_for_update())

            order = await get_order_for_user(session, id, user, lock=True)

            if order.status != "CREATED":
                raise ApiError(409, "INVALID_STATE_TRANSITION", f"Can't update order in status {order.status}")

            await check_rate_limit(session, user.id, "UPDATE_ORDER")

            await return_stock(session, order)
            await session.execute(delete(OrderItem).where(OrderItem.order_id == order.id))

            items = await reserve_items(session, order_update.items)
            for item in items:
                item.order_id = order.id
            session.add_all(items)

            total = sum(i.price_at_order * i.quantity for i in items)
            discount = Decimal(0)
            if order.promo_code_id:
                promo = await session.get(PromoCode, order.promo_code_id, with_for_update=True)
                d = None
                if promo_is_active(promo) and total >= promo.min_order_amount:
                    d = calc_discount(promo, total)
                if d is None:
                    order.promo_code_id = None
                    promo.current_uses -= 1
                else:
                    discount = d
            order.total_amount = total - discount
            order.discount_amount = discount

            session.add(UserOperation(user_id=user.id, operation_type="UPDATE_ORDER"))
            await session.commit()

            await session.refresh(order)
            return await to_response(session, order)

    async def cancel_order(self, id):
        user = require_role("USER", "ADMIN")
        async with SessionLocal() as session:
            order = await get_order_for_user(session, id, user, lock=True)

            if order.status not in ("CREATED", "PAYMENT_PENDING"):
                raise ApiError(409, "INVALID_STATE_TRANSITION", f"Can't cancel order in status {order.status}")

            await return_stock(session, order)

            if order.promo_code_id:
                promo = await session.get(PromoCode, order.promo_code_id, with_for_update=True)
                promo.current_uses -= 1

            order.status = "CANCELED"
            await session.commit()

            await session.refresh(order)
            return await to_response(session, order)