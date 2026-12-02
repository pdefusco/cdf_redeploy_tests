"""
Tests in the catalogue that have no suite module yet. `run.py report`
lists them in TESTS.md as planned; each moves into its suite's TRIALS
once its flows are written and pass the offline tests.

Every test in the catalogue has a suite now. Order of running:
redeploy_basic T1-T7, then W1, W2, E1, E2, E6, E5, E5b, E4, E3, E7, E7b,
E9, E9b, E8, and redeploy_basic T8, T9 last.
"""

PLANNED = {}
