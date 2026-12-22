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
WHERE run_id = ${{run_id:sqlstring}}
  AND junction_id = ${{junction_id:sqlstring}}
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
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
    AND approach_id IN (${approach_id:sqlstring})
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
    panel["transformations"] = [
        {
            "id": "filterFieldsByName",
            "options": {
                "include": {
                    "pattern": "^(simulation_time|${approach_id:regex})$"
                }
            }
        }
    ]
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
            "list": create_variables()
        },
        "time": {
            "from": "now-1h",
            "to": "now"
        }
    }

# dashboard filtrelerinin ortak ayarlari
def create_variable(name, label, query):
    return {
        "name": name,
        "label": label,
        "type": "query",
        "datasource": DATASOURCE,
        "query": query,
        "definition": query,
        "refresh": 1,
        "sort": 1,
        "multi": False,
        "includeAll": False,
        "options": [],
        "current": {}
    }


# filtrelerin birbirine bagli olarak olusturulması
def create_variables():
    return [
        create_variable(
            "scenario_id",
            "Scenario",
            """
SELECT DISTINCT scenario_id
FROM traffic.junction_metrics FINAL
ORDER BY scenario_id
""".strip()
        ),
        create_variable(
            "control_mode",
            "Control Mode",
            """
SELECT DISTINCT control_mode
FROM traffic.junction_metrics FINAL
WHERE scenario_id = ${scenario_id:sqlstring}
ORDER BY control_mode
""".strip()
        ),
        create_variable(
            "seed",
            "Seed",
            """
SELECT DISTINCT toString(seed) AS seed
FROM traffic.junction_metrics FINAL
WHERE scenario_id = ${scenario_id:sqlstring}
  AND control_mode = ${control_mode:sqlstring}
ORDER BY seed
""".strip()
        ),
        create_variable(
            "run_id",
            "Run ID",
            """
SELECT DISTINCT run_id
FROM traffic.junction_metrics FINAL
WHERE scenario_id = ${scenario_id:sqlstring}
  AND control_mode = ${control_mode:sqlstring}
  AND seed = toInt64(${seed:sqlstring})
ORDER BY run_id
""".strip()
        ),
        create_variable(
            "junction_id",
            "Junction",
            """
SELECT DISTINCT junction_id
FROM traffic.junction_metrics FINAL
WHERE run_id = ${run_id:sqlstring}
ORDER BY junction_id
""".strip()
        )
    ]

# secilen kavsaga ait yaklaşımların filtrelenmesi
def create_approach_variable():
    variable = create_variable(
        "approach_id",
        "Approach",
        """
SELECT DISTINCT approach_id
FROM traffic.approach_metrics FINAL
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
ORDER BY approach_id
""".strip()
    )

    variable["multi"] = True
    variable["includeAll"] = True
    variable["current"] = {
        "text": "All",
        "value": "$__all"
    }

    return variable

# deneysel karsılaştırma filtreleri
def create_comparison_variables():
    return [
        create_variable(
            "scenario_id",
            "Scenario",
            """
SELECT DISTINCT scenario_id
FROM traffic.junction_metrics FINAL
ORDER BY scenario_id
""".strip()
        ),
        create_variable(
            "seed",
            "Seed",
            """
SELECT DISTINCT toString(seed) AS seed
FROM traffic.junction_metrics FINAL
WHERE scenario_id = ${scenario_id:sqlstring}
ORDER BY seed
""".strip()
        ),
        create_variable(
            "junction_id",
            "Junction",
            """
SELECT DISTINCT junction_id
FROM traffic.junction_metrics FINAL
WHERE scenario_id = ${scenario_id:sqlstring}
  AND seed = toInt64(${seed:sqlstring})
ORDER BY junction_id
""".strip()
        )
    ]

# fixed ve adaptive metriklerinin sutun grafigi
def create_comparison_panel(panel_id, title, column, unit, x, y):
    query = create_comparison_query(
        f"round(avgOrNull({column}), 2) AS value"
    )

    return {
        "id": panel_id,
        "title": title,
        "type": "barchart",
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
                "min": 0
            },
            "overrides": []
        },
        "options": {
            "xField": "control_mode",
            "orientation": "vertical",
            "stacking": "none",
            "showValue": "always",
            "legend": {
                "showLegend": False
            },
            "tooltip": {
                "mode": "single"
            }
        }
    }

# deneysel karsılaştırma dashboardu
def create_comparison_dashboard():
    metrics = [
        ("Average Queue Length", "avg_queue_length", "none"),
        ("Average Waiting Time", "avg_waiting_time_s", "s"),
        ("Mean Speed", "mean_speed_mps", "velocityms"),
        ("Occupancy", "occupancy_pct", "percent"),
        ("Average Vehicle Count", "avg_vehicle_count", "none")
    ]

    panels = []

    for index, (title, column, unit) in enumerate(metrics):
        panels.append(
            create_comparison_panel(
                panel_id=index + 1,
                title=title,
                column=column,
                unit=unit,
                x=(index % 2) * 12,
                y=(index // 2) * 9
            )
        )

    summary_query = create_comparison_query(
        """
uniqExact(run_id) AS experiment_count,
count() AS window_count,
round(avgOrNull(avg_queue_length), 2) AS avg_queue_length,
round(avgOrNull(avg_waiting_time_s), 2) AS avg_waiting_time_s,
round(avgOrNull(mean_speed_mps), 2) AS mean_speed_mps
""".strip()
    )

    panels.append(
        create_table_panel(
            6, "Experiment Summary",
            summary_query, 12, 18, 12, 9
        )
    )

    dashboard = create_dashboard(
        "scenario-comparison",
        "Scenario Comparison",
        panels
    )

    dashboard["templating"]["list"] = create_comparison_variables()

    return dashboard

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

    dashboard = create_dashboard(
        "traffic-metrics",
        "Traffic Metrics",
        panels
    )

    dashboard["templating"]["list"].append(create_approach_variable())
    return dashboard


# sinyal planları ve kontrol kararlarının izlenmesi
def create_control_dashboard():
    plan_query = """
SELECT
    sim_time_s AS simulation_time_s,
    active_plan_id,
    pending_plan_id
FROM traffic.junction_metrics FINAL
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
ORDER BY sim_time_s DESC
""".strip()

    density_query = """
SELECT
    sim_time_s AS simulation_time_s,
    density_level
FROM traffic.control_commands FINAL
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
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
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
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
WHERE run_id = ${run_id:sqlstring}
  AND junction_id = ${junction_id:sqlstring}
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

# eksiksiz deneylerin karsılaştırmaya dahil edilmesi
def create_comparison_query(columns):
    return f"""
WITH complete_runs AS (
    SELECT run_id
    FROM traffic.junction_metrics FINAL
    WHERE scenario_id = ${{scenario_id:sqlstring}}
      AND seed = toInt64(${{seed:sqlstring}})
      AND control_mode IN ('fixed', 'adaptive')
      AND complete = true
      AND junction_id IN ('J1', 'J2', 'J3')
      AND window_id BETWEEN 0 AND 179
    GROUP BY run_id
    HAVING count() = 540
       AND uniqExact(junction_id) = 3
       AND uniqExact(tuple(junction_id, window_id)) = 540
       AND uniqExact(control_mode) = 1
)
SELECT
    control_mode,
    {columns}
FROM traffic.junction_metrics FINAL
WHERE run_id IN (SELECT run_id FROM complete_runs)
  AND scenario_id = ${{scenario_id:sqlstring}}
  AND seed = toInt64(${{seed:sqlstring}})
  AND junction_id = ${{junction_id:sqlstring}}
  AND complete = true
  AND window_id BETWEEN 0 AND 179
GROUP BY control_mode
ORDER BY control_mode
""".strip()


# kaynak ölçümden ilgili işlem aşamasına kadar geçen süre
def create_latency_query(table, start_column, end_column, condition="1 = 1"):
    return f"""
SELECT
    sim_time_s AS simulation_time,
    avg(dateDiff('millisecond', {start_column}, {end_column})) AS value
FROM traffic.{table} FINAL
WHERE run_id = ${{run_id:sqlstring}}
  AND junction_id = ${{junction_id:sqlstring}}
  AND {condition}
  AND {start_column} IS NOT NULL
  AND {end_column} IS NOT NULL
  AND {end_column} >= {start_column}
GROUP BY sim_time_s
ORDER BY sim_time_s
""".strip()

def create_batch_panel(panel_id, title, columns, unit, x, y):
    extra_filter = "AND completed_windows + incomplete_windows > 0" if unit == "percent" else ""
    query = f"""
SELECT
    batch_id AS batch,
    {columns}
FROM traffic.system_performance FINAL
WHERE run_ids = [${{run_id:sqlstring}}]
  {extra_filter}
ORDER BY batch_id
""".strip()

    panel = create_metric_panel(
        panel_id=panel_id,
        title=title,
        column="avg_queue_length",
        unit=unit,
        x=x,
        y=y
    )

    panel["targets"] = [create_target(query)]
    panel["fieldConfig"]["overrides"] = [
        {
            "matcher": {
                "id": "byName",
                "options": "batch"
            },
            "properties": [
                {"id": "unit", "value": "none"},
                {"id": "decimals", "value": 0}
            ]
        }
    ]
    panel["options"]["legend"]["showLegend"] = True

    return panel

# sistemin farklı aşamalarındaki gecikmeler
def create_performance_dashboard():
    metrics = [
        (
            "Spark Processing Latency",
            "junction_metrics",
            "source_last_produced_at_utc",
            "processed_at_utc",
            "1 = 1"
        ),
        (
            "Decision Latency",
            "control_commands",
            "processed_at_utc",
            "command_created_at_utc",
            "1 = 1"
        ),
        (
            "KEEP Response Latency",
            "control_events",
            "source_last_produced_at_utc",
            "event_at_utc",
            "event_type = 'kept'"
        ),
        (
            "SWITCH End-to-End Latency",
            "control_events",
            "source_last_produced_at_utc",
            "applied_at_utc",
            "event_type = 'applied'"
        )
    ]

    panels = []

    for index, (title, table, start, end, condition) in enumerate(metrics):
        panel = create_metric_panel(
            panel_id=index + 1,
            title=title,
            column="avg_queue_length",
            unit="ms",
            x=(index % 2) * 12,
            y=(index // 2) * 9
        )

        panel["targets"] = [
            create_target(
                create_latency_query(table, start, end, condition)
            )
        ]

        panels.append(panel)

    panels.extend([
        create_batch_panel(
            5,
            "System Throughput (records/s)",
            "throughput_rps AS throughput",
            "suffix: records/s",
            0, 18
        ),
        create_batch_panel(
            6,
            "Record Counts",
            """
            input_records AS input,
            accepted_records AS accepted,
            rejected_records AS rejected,
            duplicate_records AS duplicates
            """,
            "short",
            12, 18
        ),
        create_batch_panel(
            7,
            "Window Completeness",
            """
            completed_windows AS complete,
            incomplete_windows AS incomplete
            """,
            "short",
            0, 27
        ),
        create_batch_panel(
            8,
            "Window Completion Rate",
            """
            100.0 * completed_windows /
            nullIf(completed_windows + incomplete_windows, 0)
            AS completion_rate
            """,
            "percent",
            12, 27
        )
    ])

    return create_dashboard(
        "system-performance",
        "System Performance",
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
    save_dashboard(
        "scenario_comparison.json",
        create_comparison_dashboard()
    )
    save_dashboard("system_performance.json", create_performance_dashboard())