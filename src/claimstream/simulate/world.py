"""Where the claims come from: a small invented world, or the public CMS synthetic files."""

from __future__ import annotations

import csv
import datetime as dt
import io
import random
import zipfile
import zlib
from collections import defaultdict
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path

DAY = dt.timedelta(days=1)


@dataclass(frozen=True)
class Claim:
    claim_id: str
    claim_type: str
    member_id: str
    provider_id: str
    service_from: dt.date | None
    service_to: dt.date | None
    service_group: str | None
    paid_amount: Decimal
    diagnosis_codes: tuple[str, ...]
    procedure_codes: tuple[str, ...]


@dataclass(frozen=True)
class MemberRecord:
    member_id: str
    effective_from: dt.date
    recorded_at: dt.datetime
    birth_date: dt.date
    death_date: dt.date | None
    sex: str
    state_code: str
    county_code: str
    part_a_months: int
    part_b_months: int

    def with_death(self, day: dt.date, told_after_days: int) -> MemberRecord:
        told = dt.datetime.combine(day + told_after_days * DAY, dt.time(9))
        return replace(self, death_date=day, recorded_at=told)


@dataclass
class World:
    members: list[MemberRecord]
    claims: list[Claim]
    # Members without any cover. The built-in world gives them no claims of their own.
    uncovered: list[str] = field(default_factory=list)


# Real ICD-9 codes of every mapping kind, from one clear match to a combination of codes.
_ICD9 = [
    "4019",
    "25000",
    "2724",
    "486",
    "42731",
    "4280",
    "41401",
    "5990",
    "V5861",
    "78650",
    "2859",
    "0010",
    "7295",
]
_OUTPATIENT = {"99213": 75, "85025": 12, "80053": 15, "71020": 40, "93000": 25, "36415": 5, "97110": 60}
_STAYS = {"470": 12500, "871": 9800, "291": 7400, "392": 4900, "194": 6100}


def built_in_world(claims: int = 5_000, seed: int = 7) -> World:
    """An invented world with no fraud in it, so every alert can be traced to a planted case."""
    rng = random.Random(seed)
    people = max(60, claims // 12)
    providers = [f"P{i:04d}" for i in range(max(12, claims // 150))]
    members, uncovered = [], []
    for i in range(people):
        member_id = f"M{i:06d}"
        covered = i % 40 != 0
        born = dt.date(1925, 1, 1) + rng.randrange(0, 45 * 365) * DAY
        state = f"{rng.randrange(1, 55):02d}"
        for year in (2008, 2009, 2010):
            if year > 2008 and rng.random() < 0.15:
                state = f"{rng.randrange(1, 55):02d}"
            months = 12 if covered else 0
            told = dt.datetime(year, 1, 1) + rng.randrange(0, 40) * DAY
            members.append(
                MemberRecord(
                    member_id, dt.date(year, 1, 1), told, born, None, "MF"[i % 2], state,
                    f"{rng.randrange(1, 999):03d}", months, months,
                )
            )  # fmt: skip
        if not covered:
            uncovered.append(member_id)

    out: list[Claim] = []
    stays: dict[str, list[tuple[dt.date, dt.date]]] = defaultdict(list)
    seen: set[tuple] = set()
    blocked = set(uncovered)
    while len(out) < claims:
        member_id = f"M{rng.randrange(people):06d}"
        if member_id in blocked:
            continue
        day = dt.date(2008, 1, 5) + rng.randrange(0, 1040) * DAY
        inpatient = rng.random() < 0.08
        until = day + rng.randrange(3, 12) * DAY if inpatient else day
        # Nobody has two stays at once, or a visit during a stay.
        if any(day <= b and until >= a for a, b in stays[member_id]):
            continue
        if inpatient and any(c[0] == member_id and day <= c[2] <= until for c in seen):
            continue
        prices = _STAYS if inpatient else _OUTPATIENT
        group = rng.choice(list(prices))
        provider_id = rng.choice(providers)
        procedures = (
            () if inpatient else tuple(sorted({group, *rng.sample(list(_OUTPATIENT), rng.randrange(0, 3))}))
        )
        key = (member_id, provider_id, day, procedures)
        if key in seen:
            continue
        seen.add(key)
        if inpatient:
            stays[member_id].append((day, until))
        kind = "INPATIENT" if inpatient else rng.choice(["OUTPATIENT", "OUTPATIENT", "PROFESSIONAL"])
        paid = Decimal(round(prices[group] * rng.lognormvariate(0, 0.2), 2)).quantize(Decimal("0.01"))
        codes = tuple(rng.sample(_ICD9, rng.randrange(1, 5)))
        out.append(
            Claim(
                f"C{len(out):08d}", kind, member_id, provider_id, day, until, group, paid, codes, procedures
            )
        )
    return World(members, out, uncovered)


def _rows(path: Path):
    with zipfile.ZipFile(path) as z, z.open(z.namelist()[0]) as raw:
        yield from csv.DictReader(io.TextIOWrapper(raw, "ascii"))


def _date(text: str) -> dt.date | None:
    return dt.datetime.strptime(text, "%Y%m%d").date() if text else None


def cms_world(folder: str | Path, claims: int = 50_000, seed: int = 7) -> World:
    """Hospital claims from the CMS 2008-2010 synthetic files (DE-SynPUF, sample 1).

    Takes whole members, so every history is complete. CMS publishes no 2010 member file for
    this sample; the 2009 record simply stays in force, as it would in a real feed.
    """
    folder = Path(folder)
    share = min(1.0, claims / 820_000)

    def chosen(member_id: str) -> bool:
        return zlib.crc32(f"{seed}{member_id}".encode()) / 2**32 < share

    members: list[MemberRecord] = []
    for year in (2008, 2009):
        for row in _rows(folder / f"bene_{year}.zip"):
            if chosen(row["DESYNPUF_ID"]):
                record = MemberRecord(
                    member_id=row["DESYNPUF_ID"],
                    effective_from=dt.date(year, 1, 1),
                    recorded_at=dt.datetime(year, 1, 15, 9),
                    birth_date=_date(row["BENE_BIRTH_DT"]),
                    death_date=None,
                    sex="M" if row["BENE_SEX_IDENT_CD"] == "1" else "F",
                    state_code=row["SP_STATE_CODE"],
                    county_code=row["BENE_COUNTY_CD"],
                    part_a_months=int(row["BENE_HI_CVRAGE_TOT_MONS"]),
                    part_b_months=int(row["BENE_SMI_CVRAGE_TOT_MONS"]),
                )
                members.append(record)
                if row["BENE_DEATH_DT"]:
                    members.append(record.with_death(_date(row["BENE_DEATH_DT"]), told_after_days=30))
    known = {m.member_id for m in members}

    out: list[Claim] = []
    for file, kind, procedures in (
        ("inpatient", "INPATIENT", "ICD9_PRCDR_CD_"),
        ("outpatient", "OUTPATIENT", "HCPCS_CD_"),
    ):
        for row in _rows(folder / f"{file}.zip"):
            if row["SEGMENT"] == "1" and row["DESYNPUF_ID"] in known:
                codes = tuple(v for k, v in row.items() if k.startswith(procedures) and v)
                group = row["CLM_DRG_CD"] if kind == "INPATIENT" else (codes[0] if codes else "")
                out.append(
                    Claim(
                        claim_id=row["CLM_ID"],
                        claim_type=kind,
                        member_id=row["DESYNPUF_ID"],
                        provider_id=row["PRVDR_NUM"],
                        service_from=_date(row["CLM_FROM_DT"]),
                        service_to=_date(row["CLM_THRU_DT"]),
                        service_group=group or None,
                        paid_amount=Decimal(row["CLM_PMT_AMT"]),
                        diagnosis_codes=tuple(
                            v for k, v in row.items() if k.startswith("ICD9_DGNS_CD_") and v
                        ),
                        procedure_codes=codes,
                    )
                )
    return World(members, out)
