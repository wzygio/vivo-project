"""Shared station-code interpretation for published events and historical cases."""

_PROCESS_BY_CODE = {
    "0": "Clean",
    "1": "CVD",
    "2": "PVD",
    "3": "ELA",
    "4": "PHT",
    "5": "Dry ETCH",
    "6": "Strip",
    "7": "I/I (DOP)",
    "8": "OVEN (Cure)",
    "9": "AT &Asher",
    "A": "Wet ETCH",
    "C": "PI coat",
}


def station_section(step_id: str | None) -> str | None:
    """Resolve 科室 from the third character, preserving leading zeroes."""
    step = (step_id or "").strip()
    return _PROCESS_BY_CODE.get(step[2:3].upper())
