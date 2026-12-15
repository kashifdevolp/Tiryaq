"""Rules that decide whether a sale looks wrong. They read tables and change nothing but their own profile."""
from .profile import refresh_profile
from .rules import bad_values, duplicates, incomplete_days, missing_lines, priced_right, touched_days

__all__ = ["bad_values", "duplicates", "incomplete_days", "missing_lines", "priced_right", "refresh_profile", "touched_days"]
