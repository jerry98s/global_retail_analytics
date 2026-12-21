"""Reproducible, small source deliveries with independent control totals."""

from pathlib import Path

from demo.inputs import write_delivery

FIRST_DAY = "2026-12-01"
CUTOFFS = {1: "2026-12-10", 2: "2026-12-31"}


def fixture_rows(domain: str, version: int) -> dict[str, list[tuple]]:
    corrected = version == 2
    if domain == "finance":
        sale = ("S01", "T100", 1, 1, FIRST_DAY, "P001", "C001", "silver", "MYR", 10_000, 1_000, False)
        sales = [
            sale,
            sale,  # exact retry
            ("S02", "T100", 1, 1, FIRST_DAY, "P001", None, None, "TWD", 8_000, 0, False),
            ("S01", "T101", 1, 1, FIRST_DAY, "P001", None, None, "MYR", 3_000, 0, True),
            ("S01", "T102", 1, 1, "2026-12-08", "P001", "C001", "gold", "MYR", 12_000, 2_000, False),
        ]
        if corrected:
            sales.append(sale[:3] + (2,) + sale[4:9] + (9_500,) + sale[10:])
        controls = [
            (FIRST_DAY, "S01", "MYR", 1, 0, 9_500 if corrected else 10_000, 1_000, 0),
            (FIRST_DAY, "S02", "TWD", 1, 0, 8_000, 0, 0),
            ("2026-12-08", "S01", "MYR", 1, 0, 12_000, 2_000, 0),
        ]
        returns = []
        if corrected:
            returns.append(("S01", "R100", 1, 1, "2026-12-31", "T100", 1, "MYR", 2_000))
            controls.append(("2026-12-31", "S01", "MYR", 0, 1, 0, 0, 2_000))
        return {
            "sales": sales,
            "returns": returns,
            "product_history": [
                ("P001", "2026-01-01", "2026-12-05", "pantry"),
                ("P001", "2026-12-05", None, "specialty"),
            ],
            "finance_controls": controls,
        }
    if domain == "inventory":
        receipt = ("E001", 1, "S01", "P001", FIRST_DAY, "RECEIPT", 20)
        events = [
            receipt,
            receipt,
            ("E002", 1, "S01", "P001", FIRST_DAY, "SALE", -5),
            ("E003", 1, "S01", "P001", FIRST_DAY, "DAMAGE", -2),
            ("E004", 1, "S01", "P001", FIRST_DAY, "RETURN", 1),
        ]
        if corrected:
            events.append(("E005", 1, "S01", "P001", FIRST_DAY, "ADJUSTMENT", -3))
        return {
            "opening_balances": [("S01", "P001", FIRST_DAY, 100), ("S02", "P001", FIRST_DAY, 45)],
            "inventory_events": events,
        }
    if domain == "marketing":
        consent = [("C001", "2026-12-01 08:00:00", True)]
        if corrected:
            consent.append(("C001", "2026-12-20 08:00:00", False))
        return {
            "customers": [("C001",), ("C002",)],
            "account_links": [("A001", "C001", FIRST_DAY, None)],
            "sessions": [
                ("W001", 1, "A001", "2026-12-01 09:00:00"),
                ("W002", 1, None, "2026-12-01 10:00:00"),
            ],
            "consent_events": consent,
        }
    raise ValueError(f"Unknown domain {domain}")


def generate(root: Path) -> None:
    for version, cutoff in CUTOFFS.items():
        for domain in ("finance", "inventory", "marketing"):
            directory = root / "bronze" / domain / f"v{version}"
            if not directory.exists():
                write_delivery(directory, domain, version, cutoff, fixture_rows(domain, version))
