"""
RBAC Setup
==========
Role-Based Access Control configuration.
Actual enforcement is done via FastAPI dependencies
in api/routers/auth.py (require_role, require_admin, etc.)
This module provides app-level RBAC setup hooks.
"""

from fastapi import FastAPI


ROLE_PERMISSIONS = {
    "admin": {
        "patients": ["read", "create", "update", "delete"],
        "analytics": ["read"],
        "predictions": ["read", "create", "train"],
        "alerts": ["read", "acknowledge", "create"],
        "users": ["read", "create", "update", "delete"],
    },
    "doctor": {
        "patients": ["read"],
        "analytics": ["read"],
        "predictions": ["read", "create"],
        "alerts": ["read", "acknowledge"],
        "users": [],
    },
    "readonly": {
        "patients": ["read"],
        "analytics": ["read"],
        "predictions": ["read"],
        "alerts": ["read"],
        "users": [],
    },
}


def setup_rbac(app: FastAPI):
    """Attach RBAC config to app state for reference."""
    app.state.rbac = ROLE_PERMISSIONS
