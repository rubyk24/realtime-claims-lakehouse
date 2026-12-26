"""Downloads the public CMS files. They are fetched from CMS and never stored in this repository."""

from __future__ import annotations

import urllib.request
import zipfile
from pathlib import Path

_SYNPUF = (
    "https://www.cms.gov/research-statistics-data-and-systems/downloadable-public-use-files/synpufs/downloads"
)
FILES = {
    "bene_2008.zip": f"{_SYNPUF}/de1_0_2008_beneficiary_summary_file_sample_1.zip",
    "bene_2009.zip": f"{_SYNPUF}/de1_0_2009_beneficiary_summary_file_sample_1.zip",
    "inpatient.zip": f"{_SYNPUF}/de1_0_2008_to_2010_inpatient_claims_sample_1.zip",
    "outpatient.zip": f"{_SYNPUF}/de1_0_2008_to_2010_outpatient_claims_sample_1.zip",
    "gems_2018.zip": "https://www.cms.gov/medicare/coding/icd10/downloads/2018-icd-10-cm-general-equivalence-mappings.zip",
}


def fetch(folder: str | Path) -> None:
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    for name, url in FILES.items():
        target = folder / name
        if target.exists():
            continue
        print(f"downloading {name}")
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=120) as answer:
            partial = target.with_suffix(".part")
            partial.write_bytes(answer.read())
            partial.rename(target)
    with zipfile.ZipFile(folder / "gems_2018.zip") as z:
        z.extractall(folder / "gems")


def code_maps(folder: str | Path) -> tuple[Path, Path]:
    return Path(folder) / "gems" / "2018_I9gem.txt", Path(folder) / "gems" / "2018_I10gem.txt"
