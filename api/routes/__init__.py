# api/routes/__init__.py
from api.routes.watch import router as watch_router
from api.routes.interactions import router as interactions_router
__all__ = ["watch_router", "interactions_router"]
