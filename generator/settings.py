"""Everything you can tune, in one place."""

from dataclasses import dataclass
from datetime import date

FIRST_DAY = date(2026, 1, 1)
LAST_DAY = date(2026, 12, 31)

# Planted per 8,000 contracts. Real faults must be found by the pipeline.
FAULTS = {"R1": 40, "R2": 80, "R3": 60, "R4": 60, "R5": 50, "R6": 50, "R7": 160}

# These look like faults for a few days, then the source corrects itself.
# The pipeline must open a finding and later close it.
SELF_CORRECTING = {"R1": 15, "R2": 25, "R3": 15, "R4": 15, "R5": 10, "R6": 20, "R7": 40}


@dataclass(frozen=True)
class Settings:
    seed: int = 2026
    contracts: int = 8000

    def scaled(self, count_per_8000):
        """Keep the same share of faults when the number of contracts changes."""
        return max(2, round(count_per_8000 * self.contracts / 8000))
