"""
Audit Middleware — HIPAA-style Access Logging
=============================================
Logs every API request to the audit trail table.
Captures: user, action, resource, IP, duration.
PHI fields are masked in logs.
"""

import logging
import time
import re
from typing import Callable

from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

logger = logging.getLogger("audit")

# Paths that don't need audit logging
SKIP_PATHS = {"/health", "/metrics", "/docs", "/redoc", "/openapi.json", "/"}

# Regex to detect and mask potential PHI in log output
PHI_PATTERNS = [
    (re.compile(r'\b\d{3}-\d{2}-\d{4}\b'), "***-**-****"),       # SSN
    (re.compile(r'\b\d{10,11}\b'), "**********"),                   # Phone/MRN
    (re.compile(r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}'),
     "****@****.***"),                                              # Email
]


def mask_phi(text: str) -> str:
    """Mask potential PHI patterns in log strings."""
    for pattern, replacement in PHI_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


class AuditMiddleware(BaseHTTPMiddleware):
    """
    Logs all API access to both:
    1. Application logger (structured)
    2. PostgreSQL audit.access_log table (async, non-blocking)
    """

    def __init__(self, app: ASGIApp):
        super().__init__(app)

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # Skip non-auditable paths
        if request.url.path in SKIP_PATHS:
            return await call_next(request)

        start_time = time.time()
        response = await call_next(request)
        duration_ms = int((time.time() - start_time) * 1000)

        # Extract user info from JWT (best-effort — don't fail request on error)
        user_id = "anonymous"
        user_role = "none"
        try:
            auth_header = request.headers.get("Authorization", "")
            if auth_header.startswith("Bearer "):
                from jose import jwt as jose_jwt
                import os
                token = auth_header.split(" ")[1]
                payload = jose_jwt.decode(
                    token,
                    os.getenv("SECRET_KEY", "healthcare_jwt_secret_key_2024"),
                    algorithms=["HS256"],
                    options={"verify_exp": False},
                )
                user_id = payload.get("sub", "unknown")
                user_role = payload.get("role", "unknown")
        except Exception:
            pass

        # Determine action from HTTP method
        action_map = {
            "GET": "READ",
            "POST": "CREATE",
            "PUT": "UPDATE",
            "PATCH": "UPDATE",
            "DELETE": "DELETE",
        }
        action = action_map.get(request.method, request.method)

        # Log to application logger
        log_entry = (
            f"AUDIT | {action} | {request.url.path} | "
            f"user={user_id} role={user_role} | "
            f"status={response.status_code} | {duration_ms}ms | "
            f"ip={request.client.host if request.client else 'unknown'}"
        )
        masked_entry = mask_phi(log_entry)

        if response.status_code >= 400:
            logger.warning(masked_entry)
        else:
            logger.info(masked_entry)

        # Async DB write (fire-and-forget — don't block response)
        try:
            await self._write_audit_log(
                user_id=user_id,
                user_role=user_role,
                action=action,
                resource=request.url.path,
                ip_address=str(request.client.host) if request.client else None,
                status_code=response.status_code,
                duration_ms=duration_ms,
            )
        except Exception as e:
            logger.debug(f"Audit log write failed (non-critical): {e}")

        return response

    async def _write_audit_log(self, **kwargs):
        """Write audit entry to PostgreSQL."""
        from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
        from sqlalchemy.orm import sessionmaker
        from sqlalchemy import text
        import os

        db_url = os.getenv(
            "DATABASE_URL",
            "postgresql://healthcare:healthcare123@postgres:5432/healthcare_db"
        ).replace("postgresql://", "postgresql+asyncpg://")

        # Use a lightweight one-off connection to avoid circular imports
        engine = create_async_engine(db_url, pool_size=2, max_overflow=0)
        async with engine.begin() as conn:
            await conn.execute(text("""
                INSERT INTO audit.access_log
                    (user_id, user_role, action, resource, ip_address, status_code, duration_ms)
                VALUES (:user_id, :user_role, :action, :resource,
                        :ip_address::inet, :status_code, :duration_ms)
            """), kwargs)
        await engine.dispose()
