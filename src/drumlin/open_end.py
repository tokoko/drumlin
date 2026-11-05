"""Filling open ends of validity ranges with the as-of.

A NULL ``valid_to`` (or a sentinel like ``9999-12-31``) doesn't mean "valid
forever"; it means "still valid as of the last load". With filling declared,
drumlin replaces it on read with the end the as-of implies, so models can join
with the plain ``valid_from <= day AND day < valid_to``, and "open" means what
is actually known.

Declared, most explicit first:

1. ``drumlin.source(name, fill_open_end="valid_to")`` passed to the Project;
2. the table's own property ``drumlin.open-end = valid_to``
   (or ``valid_to:9999-12-31`` when open ends are a sentinel, not NULL).

The fill happens on every read of the input, with the as-of of the snapshot
being read; it's not part of the model's plan, so the fingerprint doesn't
change as the as-of moves. Rules: an as-of must be known (an unfilled open
end would silently match nothing); a filled column must not reach a model's
output (it would churn daily and look like closed intervals).
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.table import Table

from drumlin import gating

OPEN_END_KEY = "drumlin.open-end"


class OpenEndError(Exception):
    pass


@dataclass(frozen=True)
class OpenEnd:
    column: str
    sentinel: Any = None

    def __str__(self) -> str:
        return self.column + (f":{gating.show(self.sentinel)}" if self.sentinel is not None else "")


def parse(text: str) -> OpenEnd:
    column, _, sentinel = text.partition(":")
    if not column:
        raise OpenEndError(f"invalid open end {text!r}: expected 'column' or 'column:sentinel'")
    return OpenEnd(column, gating.parse(sentinel) if sentinel else None)


def declared(table: Table, source: gating.Source | None) -> OpenEnd | None:
    """The open end to fill for an input, if any."""
    if source is not None and source.fill_open_end is not None:
        return parse(source.fill_open_end)
    text = table.properties.get(OPEN_END_KEY)
    return parse(text) if text is not None else None


def fill_value(as_of: Any, inclusive: bool, arrow_type: pa.DataType) -> Any:
    """The end an open range gets: the as-of itself for an inclusive upper
    bound, the first value after it for an exclusive one."""
    if pa.types.is_timestamp(arrow_type):
        if not isinstance(as_of, dt.datetime):  # a date as-of: complete through that whole day
            end = dt.datetime.combine(as_of + dt.timedelta(days=1), dt.time())
            return end - dt.timedelta(microseconds=1) if inclusive else end
        return as_of if inclusive else as_of + dt.timedelta(microseconds=1)
    if isinstance(as_of, dt.datetime):
        as_of = as_of.date()
    return as_of if inclusive else as_of + dt.timedelta(days=1)


def fill(data: pa.Table, open_end: OpenEnd, value: Any) -> pa.Table:
    """Replace open ends (NULL, or the sentinel) of ``open_end.column`` with ``value``."""
    i = data.schema.get_field_index(open_end.column)
    if i < 0:
        return data  # the column isn't read
    column = data.column(i)
    is_open = pc.is_null(column)
    if open_end.sentinel is not None:
        is_open = pc.or_(is_open, pc.fill_null(pc.equal(column, pa.scalar(open_end.sentinel, column.type)), False))
    filled = pc.if_else(is_open, pa.scalar(value, column.type), column)
    return data.set_column(i, data.schema.field(i), filled)
