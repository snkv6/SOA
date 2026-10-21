from decimal import Decimal

from sqlalchemy import select

from generated.apis.promo_codes_api_base import BasePromoCodesApi
from generated.models.promo_code_response import PromoCodeResponse

from app.auth import require_role
from app.db import PromoCode, SessionLocal
from app.errors import ApiError


class PromoCodesApi(BasePromoCodesApi):

    async def create_promo_code(self, promo_code_create):
        require_role("SELLER", "ADMIN")
        data = promo_code_create
        async with SessionLocal() as session:
            exists = await session.scalar(select(PromoCode.id).where(PromoCode.code == data.code))
            if exists:
                raise ApiError(409, "PROMO_CODE_ALREADY_EXISTS", "Promo code already exists")

            pc = PromoCode(
                code=data.code,
                discount_type=data.discount_type.value,
                discount_value=Decimal(str(data.discount_value)),
                min_order_amount=Decimal(str(data.min_order_amount)),
                max_uses=data.max_uses,
                valid_from=data.valid_from,
                valid_until=data.valid_until,
                active=data.active,
            )
            session.add(pc)
            await session.commit()
            await session.refresh(pc)

            return PromoCodeResponse(
                id=pc.id,
                code=pc.code,
                discount_type=pc.discount_type,
                discount_value=float(pc.discount_value),
                min_order_amount=float(pc.min_order_amount),
                max_uses=pc.max_uses,
                current_uses=pc.current_uses,
                valid_from=pc.valid_from,
                valid_until=pc.valid_until,
                active=pc.active,
            )
