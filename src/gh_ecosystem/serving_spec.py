"""Declarative single source of truth for the Gold Trino tables, Superset dashboard, and SQL query pack."""

import re
from pathlib import Path

DASHBOARD_SLUG = "gh-ecosystem-mandatory-analytics"
DASHBOARD_TITLE = "GH Ecosystem — Mandatory Analytics"
QUERY_PACK_PATH = "k8s/superset/queries.sql"

DATABASE_SPEC = {
    "database_name": "Trino Gold",
    "sqlalchemy_uri": "trino://admin@trino:8080/iceberg/gold",
}

GOLD_TABLES = (
    {"table_name": "event_volume_daily", "schema": "gold", "has_event_count": True, "has_repo_id": False},
    {"table_name": "active_repositories_daily", "schema": "gold", "has_event_count": False, "has_repo_id": False},
    {"table_name": "temporal_activity", "schema": "gold", "has_event_count": True, "has_repo_id": False},
    {"table_name": "repository_activity_daily", "schema": "gold", "has_event_count": True, "has_repo_id": True},
    {"table_name": "contributor_concentration_daily", "schema": "gold", "has_event_count": False, "has_repo_id": True},
    {"table_name": "repository_growth_daily", "schema": "gold", "has_event_count": False, "has_repo_id": True},
    {"table_name": "issue_pr_relationships_daily", "schema": "gold", "has_event_count": False, "has_repo_id": True},
    {"table_name": "community_development_daily", "schema": "gold", "has_event_count": False, "has_repo_id": True},
)


def _metric(column_name, aggregate="SUM", label=None):
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": column_name},
        "aggregate": aggregate,
        "label": label or f"{aggregate}({column_name})",
    }


_DEFAULT_TIME_FILTER = {
    "clause": "WHERE",
    "comparator": "No filter",
    "expressionType": "SIMPLE",
    "operator": "TEMPORAL_RANGE",
    "subject": "event_date",
}


def _apply_temporal_binding(params, query):
    """Attach event_date granularity and a No-filter TEMPORAL_RANGE so Dashboard time filters apply."""
    params["granularity_sqla"] = "event_date"
    params["time_range"] = "No filter"
    params["adhoc_filters"] = [dict(_DEFAULT_TIME_FILTER)]
    query["granularity"] = "event_date"
    query["time_range"] = "No filter"


def _bar_chart(
    *,
    key,
    slice_name,
    table_name,
    x_axis,
    metrics,
    groupby=(),
    row_limit=100,
    order_desc=True,
    orderby_col=None,
    orderby_asc=None,
    show_legend=False,
    stack=None,
    x_axis_sort_series=None,
    x_axis_sort_series_ascending=None,
    x_axis_label_rotation=None,
):
    columns = [x_axis, *groupby]
    params = {
        "viz_type": "echarts_timeseries_bar",
        "metrics": list(metrics),
        "groupby": list(groupby),
        "x_axis": x_axis,
        "row_limit": row_limit,
        "order_desc": order_desc,
        "show_legend": show_legend,
        "adhoc_filters": [],
    }
    if stack is not None:
        params["stack"] = stack
    if x_axis_sort_series is not None:
        params["x_axis_sort_series"] = x_axis_sort_series
    if x_axis_sort_series_ascending is not None:
        params["x_axis_sort_series_ascending"] = x_axis_sort_series_ascending
    if x_axis_label_rotation is not None:
        params["xAxisLabelRotation"] = x_axis_label_rotation
    sort_target = orderby_col if orderby_col is not None else metrics[0]
    sort_asc = (not order_desc) if orderby_asc is None else orderby_asc
    query = {
        "columns": columns,
        "metrics": list(metrics),
        "orderby": [[sort_target, sort_asc]],
        "row_limit": row_limit,
        "series_limit": 0,
        "order_desc": order_desc,
    }
    _apply_temporal_binding(params, query)
    query_context = {
        "datasource": {"id": f"__DATASET_ID:{table_name}__", "type": "table"},
        "force": False,
        "queries": [query],
        "result_format": "json",
        "result_type": "full",
    }
    return {
        "key": key,
        "slice_name": slice_name,
        "table_name": table_name,
        "viz_type": "echarts_timeseries_bar",
        "supports_repo_filter": False,
        "params_template": params,
        "query_template": query_context,
    }


def _table_chart(
    *,
    key,
    slice_name,
    table_name,
    groupby,
    metrics,
    order_metric,
    order_desc=True,
    row_limit=50,
    supports_repo_filter=True,
):
    params = {
        "viz_type": "table",
        "query_mode": "aggregate",
        "groupby": list(groupby),
        "metrics": list(metrics),
        "row_limit": row_limit,
        "order_desc": order_desc,
        "adhoc_filters": [],
    }
    query = {
        "columns": list(groupby),
        "metrics": list(metrics),
        "orderby": [[order_metric, not order_desc]],
        "row_limit": row_limit,
        "order_desc": order_desc,
    }
    _apply_temporal_binding(params, query)
    query_context = {
        "datasource": {"id": f"__DATASET_ID:{table_name}__", "type": "table"},
        "force": False,
        "queries": [query],
        "result_format": "json",
        "result_type": "full",
    }
    return {
        "key": key,
        "slice_name": slice_name,
        "table_name": table_name,
        "viz_type": "table",
        "supports_repo_filter": supports_repo_filter,
        "params_template": params,
        "query_template": query_context,
    }


_M_EVENT_COUNT = _metric("event_count", "SUM", "Event count")
_M_ACTIVE_REPOS = _metric("active_repository_count", "SUM", "Active repositories")
_M_UNIQUE_CONTRIB = _metric("unique_contributors", "SUM", "Unique contributors")
_M_PUSH_COUNT = _metric("push_count", "SUM", "Pushes")
_M_ISSUE_COUNT = _metric("issue_count", "SUM", "Issues")
_M_PR_COUNT = _metric("pull_request_count", "SUM", "Pull requests")
_M_FORK_COUNT = _metric("fork_count", "SUM", "Forks")
_M_ACTIVE_CONTRIB = _metric("active_contributors", "SUM", "Active contributors")
_M_NEW_CONTRIB = _metric("new_contributors", "SUM", "New contributors")
_M_RETURNING_CONTRIB = _metric("returning_contributors", "SUM", "Returning contributors")
_M_NEW_SHARE = _metric("new_contributor_share", "AVG", "New contributor share")
_M_TOP_SHARE = _metric("top_contributor_share", "AVG", "Top contributor share")
_M_HHI = _metric("contributor_hhi", "AVG", "Contributor HHI")
_M_PREV_COUNT = _metric("previous_day_event_count", "SUM", "Previous day events")
_M_REL_GROWTH = _metric("relative_growth", "MAX", "Relative growth")
_M_GROWTH_RANK = _metric("growth_rank", "MIN", "Growth rank")
_M_EXPLICIT_LINKS = _metric("explicit_link_count", "SUM", "Explicit links")
_M_CLOSING_LINKS = _metric("closing_link_count", "SUM", "Closing links")
_M_LINKED_PRS = _metric("linked_pr_count", "SUM", "Linked PRs")
_M_LINKED_ISSUES = _metric("linked_issue_count", "SUM", "Linked issues")
_M_OBS_ISSUES = _metric("observed_issue_match_count", "SUM", "Observed issue matches")

CHART_SPECS = (
    _bar_chart(
        key="event_volume_by_type",
        slice_name="Gold event volume by type",
        table_name="event_volume_daily",
        x_axis="event_type",
        metrics=[_M_EVENT_COUNT],
        row_limit=100,
        order_desc=True,
        show_legend=False,
        x_axis_label_rotation=45,
    ),
    _bar_chart(
        key="active_repositories_daily",
        slice_name="Active repositories over time",
        table_name="active_repositories_daily",
        x_axis="event_date",
        metrics=[_M_ACTIVE_REPOS],
        row_limit=1000,
        order_desc=False,
        orderby_col="event_date",
        orderby_asc=True,
        show_legend=False,
    ),
    _bar_chart(
        key="temporal_activity_hourly",
        slice_name="Hourly event activity (UTC)",
        table_name="temporal_activity",
        x_axis="event_hour",
        groupby=("event_type",),
        metrics=[_M_EVENT_COUNT],
        row_limit=1000,
        order_desc=False,
        orderby_col="event_hour",
        orderby_asc=True,
        show_legend=True,
        stack="Stack",
        x_axis_sort_series="name",
        x_axis_sort_series_ascending=True,
    ),
    _table_chart(
        key="repository_activity_patterns",
        slice_name="Push / Issue / PR / Fork patterns",
        table_name="repository_activity_daily",
        groupby=("event_date", "repo_id"),
        metrics=[
            _M_EVENT_COUNT,
            _M_UNIQUE_CONTRIB,
            _M_PUSH_COUNT,
            _M_ISSUE_COUNT,
            _M_PR_COUNT,
            _M_FORK_COUNT,
        ],
        order_metric=_M_EVENT_COUNT,
        order_desc=True,
    ),
    _table_chart(
        key="community_development_daily",
        slice_name="Community contributors (active, new, returning)",
        table_name="community_development_daily",
        groupby=("event_date", "repo_id"),
        metrics=[
            _M_ACTIVE_CONTRIB,
            _M_NEW_CONTRIB,
            _M_RETURNING_CONTRIB,
            _M_NEW_SHARE,
        ],
        order_metric=_M_ACTIVE_CONTRIB,
        order_desc=True,
    ),
    _table_chart(
        key="contributor_concentration_daily",
        slice_name="Contributor concentration (top share & HHI)",
        table_name="contributor_concentration_daily",
        groupby=("event_date", "repo_id"),
        metrics=[_M_TOP_SHARE, _M_HHI],
        order_metric=_M_HHI,
        order_desc=True,
    ),
    _table_chart(
        key="repository_growth_fast_growth",
        slice_name="Repository growth & fast-growth ranking",
        table_name="repository_growth_daily",
        groupby=("event_date", "repo_id"),
        metrics=[
            _M_EVENT_COUNT,
            _M_PREV_COUNT,
            _M_REL_GROWTH,
            _M_GROWTH_RANK,
        ],
        order_metric=_M_GROWTH_RANK,
        order_desc=False,
    ),
    _table_chart(
        key="issue_pr_relationships_daily",
        slice_name="Issue-to-PR explicit & closing links",
        table_name="issue_pr_relationships_daily",
        groupby=("event_date", "repo_id"),
        metrics=[
            _M_EXPLICIT_LINKS,
            _M_CLOSING_LINKS,
            _M_LINKED_PRS,
            _M_LINKED_ISSUES,
            _M_OBS_ISSUES,
        ],
        order_metric=_M_EXPLICIT_LINKS,
        order_desc=True,
    ),
)


def build_dashboard_position_json(chart_entries):
    """Build a valid Superset v2 12-column grid placing two width-6 charts per row."""
    row_ids = []
    nodes = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
    }
    for row_index in range(0, len(chart_entries), 2):
        pair = chart_entries[row_index : row_index + 2]
        row_id = f"ROW-{row_index // 2 + 1}"
        row_ids.append(row_id)
        chart_node_ids = []
        for entry in pair:
            chart_node_id = f"CHART-{entry['key']}"
            chart_node_ids.append(chart_node_id)
            nodes[chart_node_id] = {
                "type": "CHART",
                "id": chart_node_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "width": 6,
                    "height": 50,
                    "chartId": entry["chart_id"],
                    "sliceName": entry["slice_name"],
                },
            }
        nodes[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": chart_node_ids,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    nodes["GRID_ID"] = {
        "type": "GRID",
        "id": "GRID_ID",
        "children": row_ids,
        "parents": ["ROOT_ID"],
    }
    return nodes


def build_native_filters(dataset_ids, chart_ids):
    """Build Event Date (UTC) and scoped Repository ID Superset native filters."""
    all_chart_ids = [chart_ids[c["key"]] for c in CHART_SPECS]
    repo_chart_ids = [chart_ids[c["key"]] for c in CHART_SPECS if c["supports_repo_filter"]]
    non_repo_chart_ids = [chart_ids[c["key"]] for c in CHART_SPECS if not c["supports_repo_filter"]]
    return [
        {
            "id": "NATIVE_FILTER-time-range",
            "type": "NATIVE_FILTER",
            "filterType": "filter_time",
            "name": "Event Date (UTC)",
            "targets": [{}],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "controlValues": {},
            "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
            "chartsInScope": all_chart_ids,
        },
        {
            "id": "NATIVE_FILTER-repo-id",
            "type": "NATIVE_FILTER",
            "filterType": "filter_select",
            "name": "Repository ID",
            "targets": [
                {
                    "datasetId": dataset_ids["repository_activity_daily"],
                    "column": {"name": "repo_id"},
                }
            ],
            "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
            "controlValues": {
                "enableEmptyFilter": False,
                "multiSelect": True,
                "searchAllOptions": False,
            },
            "scope": {"rootPath": ["ROOT_ID"], "excluded": non_repo_chart_ids},
            "chartsInScope": repo_chart_ids,
        },
    ]


def build_bootstrap_spec():
    """Return the JSON-serializable provisioning spec consumed by k8s/superset/bootstrap.py."""
    dataset_tokens = {t["table_name"]: f"__DATASET_ID:{t['table_name']}__" for t in GOLD_TABLES}
    chart_tokens = {c["key"]: f"__CHART_ID:{c['key']}__" for c in CHART_SPECS}
    chart_entries = [
        {"key": c["key"], "chart_id": chart_tokens[c["key"]], "slice_name": c["slice_name"]}
        for c in CHART_SPECS
    ]
    return {
        "database": dict(DATABASE_SPEC),
        "datasets": [dict(t) for t in GOLD_TABLES],
        "charts": [dict(c) for c in CHART_SPECS],
        "dashboard": {
            "slug": DASHBOARD_SLUG,
            "title": DASHBOARD_TITLE,
            "position_template": build_dashboard_position_json(chart_entries),
            "native_filters_template": build_native_filters(dataset_tokens, chart_tokens),
        },
    }


_QUERY_TAG_RE = re.compile(r"^\s*--\s*@query:\s*(.*?)\s*$")


def load_query_pack(path):
    """Parse '-- @query: <name>' SQL sections, stripping pure comment lines and trailing semicolons."""
    text = Path(path).read_text(encoding="utf-8")
    sections = {}
    current_name = None
    current_lines = []

    def _flush():
        if current_name is None:
            return
        sql = "\n".join(current_lines).strip().rstrip(";").strip()
        if not sql:
            raise ValueError(f"Empty SQL body for query {current_name!r} in {path}")
        sections[current_name] = sql

    for line in text.splitlines():
        match = _QUERY_TAG_RE.match(line)
        if match:
            _flush()
            name = match.group(1).strip()
            if not name or not re.fullmatch(r"[a-z][a-z0-9_]*", name):
                raise ValueError(f"Invalid query tag name {name!r} in {path}")
            if name in sections:
                raise ValueError(f"Duplicate query tag {name!r} in {path}")
            current_name = name
            current_lines = []
        elif current_name is not None:
            if line.lstrip().startswith("--"):
                continue
            current_lines.append(line)

    _flush()
    if not sections:
        raise ValueError(f"No '-- @query: <name>' sections found in {path}")
    return sections

