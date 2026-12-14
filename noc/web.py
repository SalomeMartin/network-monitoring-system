
import os
import sqlite3
import pandas as pd
from flask import Flask, render_template, redirect, url_for
from . import config
from .pipeline import run_pipeline

app = Flask(__name__)


def query_df(sql):
    if not os.path.exists(config.DATABASE_PATH):
        return pd.DataFrame()

    con = sqlite3.connect(config.DATABASE_PATH)
    try:
        return pd.read_sql_query(sql, con)
    finally:
        con.close()


@app.route("/")
def dashboard():
    kpi = query_df("SELECT * FROM kpi_clean")
    incidents = query_df(
        "SELECT * FROM incidents ORDER BY start DESC"
    )
    suspects = query_df(
        "SELECT * FROM sleeping_suspects ORDER BY intervals DESC"
    )

    summary = {
        "rows": 0,
        "cells": 0,
        "traffic": 0,
        "prb": 0
    }

    heatmap = {
        "times": [],
        "rows": []
    }

    if not kpi.empty:
        kpi["ts"] = pd.to_datetime(kpi["ts"], errors="coerce")
        kpi["traffic_gb"] = pd.to_numeric(
            kpi["traffic_gb"], errors="coerce"
        )
        kpi["prb_util"] = pd.to_numeric(
            kpi["prb_util"], errors="coerce"
        )

        summary = {
            "rows": len(kpi),
            "cells": kpi["cell_id"].nunique(),
            "traffic": round(
                kpi["traffic_gb"].fillna(0).sum(), 2
            ),
            "prb": round(kpi["prb_util"].mean(), 2)
        }

        pivot = kpi.pivot_table(
            index="cell_id",
            columns="ts",
            values="prb_util",
            aggfunc="mean"
        ).sort_index(axis=1)

        heatmap = {
            "times": [
                x.strftime("%d %b %H:%M")
                for x in pivot.columns
            ],
            "rows": [
                {
                    "cell": str(idx),
                    "values": [
                        None if pd.isna(v) else round(float(v), 1)
                        for v in row
                    ]
                }
                for idx, row in pivot.iterrows()
            ]
        }

    return render_template(
        "index.html",
        summary=summary,
        incidents=incidents.to_dict("records"),
        suspects=suspects.to_dict("records"),
        heatmap=heatmap
    )


@app.route("/run")
def run():
    run_pipeline()
    return redirect(url_for("dashboard"))
