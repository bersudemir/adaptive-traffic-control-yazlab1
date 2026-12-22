import json
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parents[1]
DASHBOARD_DIR = BASE_DIR / "infra" / "grafana" / "dashboards"

DATASOURCE = {
    "type": "grafana-clickhouse-datasource",
    "uid": "traffic-clickhouse"
}


# panellerin ortak sorgu ayarlari
def create_target(query):
    return {
        "refId": "A",
        "datasource": DATASOURCE,
        "editorType": "sql",
        "queryType": "table",
        "format": 1,
        "rawSql": query
    }


# simulasyon zamanına gore metrik grafigi
def create_metric_panel(panel_id, title, column, unit, x, y):
    query = f"""
SELECT
    sim_time_s AS simulation_time,
    {column} AS value
FROM traffic.junction_metrics FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
ORDER BY sim_time_s
""".strip()

    return {
        "id": panel_id,
        "title": title,
        "type": "xychart",
        "datasource": DATASOURCE,
        "gridPos": {
            "x": x,
            "y": y,
            "w": 12,
            "h": 9
        },
        "targets": [create_target(query)],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": 2,
                "custom": {
                    "show": "both",
                    "lineWidth": 2,
                    "pointSize": {
                        "fixed": 5
                    }
                }
            },
            "overrides": [
                {
                    "matcher": {
                        "id": "byName",
                        "options": "simulation_time"
                    },
                    "properties": [
                        {
                            "id": "unit",
                            "value": "s"
                        },
                        {
                            "id": "decimals",
                            "value": 0
                        }
                    ]
                }
            ]
        },
        "options": {
            "seriesMapping": "auto",
            "series": [],
            "legend": {
                "showLegend": False
            },
            "tooltip": {
                "mode": "single"
            }
        }
    }


# kavsaktaki yaklaşımların kuyruk uzunluklarini karşılaştır
def create_approach_panel():
    query = """
SELECT
    sim_time_s AS simulation_time,
    maxIfOrNull(avg_queue_length, approach_id = 'main_east') AS main_east,
    maxIfOrNull(avg_queue_length, approach_id = 'main_west') AS main_west,
    maxIfOrNull(avg_queue_length, approach_id = 'side_north') AS side_north,
    maxIfOrNull(avg_queue_length, approach_id = 'side_south') AS side_south
FROM traffic.approach_metrics FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
GROUP BY sim_time_s
ORDER BY sim_time_s
""".strip()

    panel = create_metric_panel(
        panel_id=6,
        title="Approach Queue Length",
        column="avg_queue_length",
        unit="none",
        x=12,
        y=18
    )

    panel["targets"] = [create_target(query)]
    panel["options"]["legend"]["showLegend"] = True
    panel["options"]["legend"]["placement"] = "bottom"
    panel["options"]["legend"]["displayMode"] = "list"

    return panel

# sinyal kararlarının tablo olarak gösterilmesi
def create_table_panel(panel_id, title, query, x, y, w, h):
    return {
        "id": panel_id,
        "title": title,
        "type": "table",
        "datasource": DATASOURCE,
        "gridPos": {
            "x": x,
            "y": y,
            "w": w,
            "h": h
        },
        "targets": [create_target(query)],
        "fieldConfig": {
            "defaults": {},
            "overrides": []
        },
        "options": {
            "showHeader": True,
            "cellHeight": "sm"
        }
    }

def create_dashboard(uid, title, panels):
    return {
        "uid": uid,
        "title": title,
        "schemaVersion": 41,
        "version": 1,
        "editable": False,
        "timezone": "browser",
        "refresh": "5s",
        "tags": ["traffic-control"],
        "panels": panels,
        "templating": {
            "list": []
        },
        "time": {
            "from": "now-1h",
            "to": "now"
        }
    }


def create_traffic_dashboard():
    metrics = [
        ("Average Vehicle Count", "avg_vehicle_count", "none"),
        ("Average Queue Length", "avg_queue_length", "none"),
        ("Average Waiting Time", "avg_waiting_time_s", "s"),
        ("Mean Speed", "mean_speed_mps", "velocityms"),
        ("Occupancy", "occupancy_pct", "percent")
    ]

    panels = []

    for index, (title, column, unit) in enumerate(metrics):
        panel = create_metric_panel(
            panel_id=index + 1,
            title=title,
            column=column,
            unit=unit,
            x=(index % 2) * 12,
            y=(index // 2) * 9
        )

        panels.append(panel)
    
    panels.append(create_approach_panel())

    return create_dashboard(
        "traffic-metrics",
        "Traffic Metrics",
        panels
    )


# sinyal planları ve kontrol kararlarının izlenmesi
def create_control_dashboard():
    plan_query = """
SELECT
    sim_time_s AS simulation_time_s,
    active_plan_id,
    pending_plan_id
FROM traffic.junction_metrics FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
ORDER BY sim_time_s DESC
""".strip()

    density_query = """
SELECT
    sim_time_s AS simulation_time_s,
    density_level
FROM traffic.control_commands FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
ORDER BY sim_time_s DESC
""".strip()

    command_query = """
SELECT
    sim_time_s AS simulation_time_s,
    action,
    current_plan_id,
    target_plan_id,
    density_level,
    reason
FROM traffic.control_commands FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
ORDER BY sim_time_s DESC
""".strip()

    event_query = """
SELECT
    sim_time_s AS simulation_time_s,
    event_type,
    previous_plan_id,
    active_plan_id,
    target_plan_id,
    applied_sim_time_s,
    reason
FROM traffic.control_events FINAL
WHERE run_id = 'n5-test-7a250d8e'
  AND junction_id = 'J1'
ORDER BY sim_time_s DESC
""".strip()

    panels = [
        create_table_panel(
            1, "Active Signal Plan",
            plan_query, 0, 0, 12, 8
        ),
        create_table_panel(
            2, "Density Classification",
            density_query, 12, 0, 12, 8
        ),
        create_table_panel(
            3, "Control Decisions",
            command_query, 0, 8, 24, 10
        ),
        create_table_panel(
            4, "Signal Control Events",
            event_query, 0, 18, 24, 10
        )
    ]

    return create_dashboard(
        "signal-control",
        "Signal Control",
        panels
    )

# dashboard json dosyasi
def save_dashboard(filename, dashboard):
    DASHBOARD_DIR.mkdir(parents=True, exist_ok=True)

    path = DASHBOARD_DIR / filename

    path.write_text(
        json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8"
    )

    print(f"[CREATED] {path.name}")


if __name__ == "__main__":
    save_dashboard(
        "traffic_metrics.json",
        create_traffic_dashboard()
    )
    save_dashboard(
        "signal_control.json",
        create_control_dashboard()
    )