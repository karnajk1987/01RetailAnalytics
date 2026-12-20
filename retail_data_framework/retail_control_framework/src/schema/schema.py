from dataclasses import dataclass

@dataclass(frozen=True)
class Field:
    name: str
    dtype: str
    required: bool = False
