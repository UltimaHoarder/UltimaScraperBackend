"""Look profiles up one user at a time instead of joining all of them."""

from typing import Any

from sqlalchemy import Select, select
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import ColumnElement
from sqlalchemy.sql.selectable import FromClause
from ultima_scraper_db_archive import UserInfoModel, UserModel

from ...helpers.errors import UnsupportedObjectError


def probe_profiles(q: Select[Any], *columns: Any) -> Select[Any]:
    """Select ``columns`` from a users query, probing the profile of each user it reads.

    PostgreSQL underestimates how many profiles match price and count filters,
    and then starts from all of those. OFFSET 0 keeps it from flattening this
    correlated lookup into such a broad profile join.
    """
    info_table = UserInfoModel.__table__
    probe = (
        select(*info_table.c)
        .where(UserInfoModel.user_id == UserModel.id)
        .correlate(UserModel)
        .offset(0)
        .lateral("profile_probe")
    )
    replacements: dict[Any, Any] = {
        info_table: probe,
        **{column: probe.c[column.name] for column in info_table.c},
    }

    def replace(element: Any, **_kw: Any) -> Any:
        return replacements.get(element)

    def adapt_column[C: ColumnElement[Any]](expression: C) -> C:
        return visitors.replacement_traverse(expression, {}, replace)

    def adapt_from(source: FromClause) -> FromClause:
        adapted = visitors.replacement_traverse(source, {}, replace)
        if not isinstance(adapted, FromClause):
            raise UnsupportedObjectError("A FROM clause was replaced by a non-FROM element")
        return adapted

    query = select(*(adapt_column(column) for column in columns)).select_from(
        *(adapt_from(source) for source in q.get_final_froms())
    )
    if q.whereclause is not None:
        query = query.where(adapt_column(q.whereclause))
    return query
