"""Provision the Superset database, Gold datasets, 8 charts, and dashboard via REST API."""

import base64
import copy
import json
import os
import sys

BASE_URL = "http://127.0.0.1:8088"
PUBLIC_URL = "http://localhost:8088"
_DATASET_COLUMN_PUT_FIELDS = frozenset({
    "advanced_data_type",
    "column_name",
    "description",
    "expression",
    "extra",
    "filterable",
    "groupby",
    "id",
    "is_active",
    "is_dttm",
    "python_date_format",
    "type",
    "uuid",
    "verbose_name",
})


def _resolve_placeholders(obj, replacements):
    """Recursively replace exact string tokens inside nested dicts and lists."""
    if isinstance(obj, str):
        return replacements.get(obj, obj)
    if isinstance(obj, list):
        return [_resolve_placeholders(item, replacements) for item in obj]
    if isinstance(obj, dict):
        return {k: _resolve_placeholders(v, replacements) for k, v in obj.items()}
    return obj


def _make_api_client():
    import requests

    session = requests.Session()
    login = session.post(
        f"{BASE_URL}/api/v1/security/login",
        json={
            "username": "admin",
            "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db",
            "refresh": False,
        },
        timeout=30,
    )
    login.raise_for_status()
    session.headers.update({
        "Authorization": f"Bearer {login.json()['access_token']}",
        "Referer": BASE_URL,
    })
    csrf = session.get(f"{BASE_URL}/api/v1/security/csrf_token/", timeout=30)
    csrf.raise_for_status()
    session.headers.update({"X-CSRFToken": csrf.json()["result"]})

    def api(method, path, **kwargs):
        response = session.request(method, f"{BASE_URL}{path}", timeout=60, **kwargs)
        if response.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {response.status_code}: {response.text}")
        return response.json() if response.text else {}

    return api


def _collection(api, name):
    return api("GET", f"/api/v1/{name}/?q=(page_size:100)")["result"]


def _upsert_database(api, db_spec):
    existing = next(
        (item for item in _collection(api, "database") if item["database_name"] == db_spec["database_name"]),
        None,
    )
    if existing is None:
        return api("POST", "/api/v1/database/", json={
            "database_name": db_spec["database_name"],
            "sqlalchemy_uri": db_spec["sqlalchemy_uri"],
            "expose_in_sqllab": True,
            "allow_ctas": False,
            "allow_cvas": False,
            "allow_dml": False,
        })["id"]
    db_id = existing["id"]
    if existing.get("sqlalchemy_uri") != db_spec["sqlalchemy_uri"]:
        api("PUT", f"/api/v1/database/{db_id}", json={"sqlalchemy_uri": db_spec["sqlalchemy_uri"]})
    return db_id


def _upsert_datasets(api, database_id, datasets_spec):
    existing_datasets = _collection(api, "dataset")
    dataset_ids = {}
    for ds_spec in datasets_spec:
        schema = ds_spec["schema"]
        table_name = ds_spec["table_name"]
        match = next(
            (
                item for item in existing_datasets
                if item.get("schema") == schema
                and item.get("table_name") == table_name
                and (item.get("database") or {}).get("id", item.get("database_id")) == database_id
            ),
            None,
        )
        if match is None:
            ds_id = api("POST", "/api/v1/dataset/", json={
                "database": database_id,
                "schema": schema,
                "table_name": table_name,
            })["id"]
        else:
            ds_id = match["id"]

        api("PUT", f"/api/v1/dataset/{ds_id}/refresh")
        detail = api("GET", f"/api/v1/dataset/{ds_id}")["result"]
        columns = []
        for col in detail.get("columns", []):
            updated = {k: copy.deepcopy(v) for k, v in col.items() if k in _DATASET_COLUMN_PUT_FIELDS}
            if updated.get("column_name") == "event_date":
                updated["is_dttm"] = True
            columns.append(updated)
        api("PUT", f"/api/v1/dataset/{ds_id}", json={
            "main_dttm_col": "event_date",
            "columns": columns,
        })
        dataset_ids[table_name] = ds_id
    return dataset_ids


def _upsert_dashboard_skeleton(api, dash_spec):
    existing = next(
        (
            item for item in _collection(api, "dashboard")
            if item.get("slug") == dash_spec["slug"] or item.get("dashboard_title") == dash_spec["title"]
        ),
        None,
    )
    if existing is not None:
        return existing["id"]
    return api("POST", "/api/v1/dashboard/", json={
        "dashboard_title": dash_spec["title"],
        "slug": dash_spec["slug"],
        "published": True,
    })["id"]


def _upsert_charts(api, charts_spec, dataset_ids, dashboard_id):
    existing_charts = _collection(api, "chart")
    charts_result = {}
    chart_ids = {}
    for chart_spec in charts_spec:
        key = chart_spec["key"]
        slice_name = chart_spec["slice_name"]
        table_name = chart_spec["table_name"]
        dataset_id = dataset_ids[table_name]

        params = copy.deepcopy(chart_spec["params_template"])
        params["datasource"] = f"{dataset_id}__table"

        query_context = copy.deepcopy(chart_spec["query_template"])
        query_context["datasource"] = {"id": dataset_id, "type": "table"}
        query_context["form_data"] = params

        payload = {
            "slice_name": slice_name,
            "viz_type": chart_spec["viz_type"],
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "params": json.dumps(params),
            "query_context": json.dumps(query_context),
            "dashboards": [dashboard_id],
        }
        match = next((item for item in existing_charts if item.get("slice_name") == slice_name), None)
        if match is None:
            chart_id = api("POST", "/api/v1/chart/", json=payload)["id"]
        else:
            chart_id = api("PUT", f"/api/v1/chart/{match['id']}", json=payload)["id"]

        data = api("GET", f"/api/v1/chart/{chart_id}/data/?force=true")
        rows = data["result"][0]["data"]
        if not rows:
            raise RuntimeError(f"Superset chart {slice_name!r} returned no rows: {data}")

        chart_ids[key] = chart_id
        charts_result[key] = {
            "chart_id": chart_id,
            "slice_name": slice_name,
            "table_name": table_name,
            "chart_url": f"{PUBLIC_URL}/explore/?slice_id={chart_id}",
            "chart_rows": len(rows),
            "chart_sample": rows[:3],
        }
    return chart_ids, charts_result


def provision(api, spec):
    """Idempotently provision database, Gold datasets, charts, and dashboard in Superset."""
    database_id = _upsert_database(api, spec["database"])
    dataset_ids = _upsert_datasets(api, database_id, spec["datasets"])
    dash_spec = spec["dashboard"]
    dashboard_id = _upsert_dashboard_skeleton(api, dash_spec)
    chart_ids, charts_result = _upsert_charts(api, spec["charts"], dataset_ids, dashboard_id)

    replacements = {f"__DATASET_ID:{name}__": ds_id for name, ds_id in dataset_ids.items()}
    replacements.update({f"__CHART_ID:{key}__": ch_id for key, ch_id in chart_ids.items()})

    position_json = _resolve_placeholders(dash_spec["position_template"], replacements)
    native_filters = _resolve_placeholders(dash_spec["native_filters_template"], replacements)
    json_metadata = {
        "native_filter_configuration": native_filters,
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "refresh_frequency": 0,
        "color_scheme": "",
    }
    api("PUT", f"/api/v1/dashboard/{dashboard_id}", json={
        "dashboard_title": dash_spec["title"],
        "slug": dash_spec["slug"],
        "published": True,
        "position_json": json.dumps(position_json),
        "json_metadata": json.dumps(json_metadata),
    })

    primary_chart = charts_result["event_volume_by_type"]
    return {
        "database_id": database_id,
        "datasets": dataset_ids,
        "dashboard_id": dashboard_id,
        "dashboard_slug": dash_spec["slug"],
        "dashboard_url": f"{PUBLIC_URL}/superset/dashboard/{dash_spec['slug']}/",
        "charts": charts_result,
        "dataset_id": dataset_ids["event_volume_daily"],
        "chart_id": primary_chart["chart_id"],
        "chart_url": primary_chart["chart_url"],
        "chart_rows": primary_chart["chart_rows"],
    }


def main():
    spec = globals().get("BOOTSTRAP_SPEC")
    if spec is None:
        encoded = os.environ.get("SUPERSET_BOOTSTRAP_SPEC_B64")
        if encoded:
            spec = json.loads(base64.b64decode(encoded).decode("utf-8"))
        else:
            raw = sys.stdin.read().strip()
            if not raw:
                raise RuntimeError("Missing bootstrap spec on stdin or SUPERSET_BOOTSTRAP_SPEC_B64")
            spec = json.loads(raw)
    api = _make_api_client()
    result = provision(api, spec)
    print("SERVING_BOOTSTRAP_JSON=" + base64.b64encode(json.dumps(result).encode("utf-8")).decode("ascii"))


if __name__ == "__main__":
    main()
