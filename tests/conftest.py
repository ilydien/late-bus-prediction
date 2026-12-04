"""Provision throwaway auth secrets before test modules import serving/api.

The serving API fails closed when AUTH_SECRET_KEY / AUTH_*_PASSWORD are absent,
so tests must set them first. Values are test-only and never used at runtime.
"""

import os

os.environ.setdefault("AUTH_SECRET_KEY", "test-only-session-secret-0123456789abcdef")
os.environ.setdefault("AUTH_ADMIN_EMAIL", "admin@metropulse.dc")
os.environ.setdefault("AUTH_ADMIN_PASSWORD", "TestAdmin!234567")
os.environ.setdefault("AUTH_USER_EMAIL", "analyst@metropulse.dc")
os.environ.setdefault("AUTH_USER_PASSWORD", "TestAnalyst!234567")
