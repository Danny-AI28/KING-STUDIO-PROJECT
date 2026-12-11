import os
from datetime import date
from typing import Optional
from fastapi import FastAPI, Depends, HTTPException, Header, Query
from fastapi.middleware.cors import CORSMiddleware
from database import query_redshift
from superset_auth import SupersetAuthError, fetch_guest_token

app = FastAPI(
    title="King Studio Data API",
    description="API cung cấp dữ liệu Gold Mart từ Amazon Redshift & Superset Guest Token",
    version="1.0.0",
)

cors_origins = [
    origin.strip()
    for origin in os.getenv("CORS_ALLOW_ORIGINS", "*").split(",")
    if origin.strip()
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins or ["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_KEY = os.getenv("API_KEY")


def verify_api_key(
    x_api_key: Optional[str] = Header(None, description="API Key trong Header"),
    api_key: Optional[str] = Query(None, description="API Key trên URL"),
):
    key = x_api_key or api_key
    if not API_KEY or key != API_KEY:
        raise HTTPException(status_code=403, detail="Invalid or missing API Key")


def verify_guest_token_access(
    x_api_key: Optional[str] = Header(None, description="API Key trong Header"),
    api_key: Optional[str] = Query(None, description="API Key trên URL"),
):
    if os.getenv("SUPERSET_GUEST_TOKEN_REQUIRE_API_KEY", "false").lower() == "true":
        verify_api_key(x_api_key=x_api_key, api_key=api_key)


def fetch_gold_table(
    table_name: str,
    date_col: str,
    start_date: Optional[date],
    end_date: Optional[date],
    game_name: Optional[str],
    limit: int,
    offset: int,
):
    sql = f"SELECT * FROM gold.{table_name} WHERE 1=1"
    params = []

    if start_date:
        sql += f" AND {date_col} >= %s"
        params.append(start_date)
    if end_date:
        sql += f" AND {date_col} <= %s"
        params.append(end_date)
    if game_name:
        sql += " AND game_name = %s"
        params.append(game_name)

    sql += f" ORDER BY {date_col} DESC LIMIT %s OFFSET %s"
    params.extend([limit, offset])

    try:
        rows = query_redshift(sql, tuple(params))
        return {
            "table": f"gold.{table_name}",
            "count": len(rows),
            "limit": limit,
            "offset": offset,
            "data": rows,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/health", tags=["System"])
def health_check():
    return {"status": "ok"}


def _issue_superset_guest_token(dashboard_id: Optional[str]):
    try:
        return fetch_guest_token(dashboard_id=dashboard_id)
    except PermissionError as e:
        raise HTTPException(status_code=403, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=500, detail=str(e))
    except SupersetAuthError as e:
        raise HTTPException(status_code=502, detail=str(e))


@app.get(
    "/api/v1/superset-guest-token",
    dependencies=[Depends(verify_guest_token_access)],
    tags=["Superset Embedded"],
)
def get_superset_guest_token(
    dashboard_id: Optional[str] = Query(
        None,
        description="Embedded Dashboard UUID trong Superset (mặc định dùng SUPERSET_DEFAULT_DASHBOARD_ID)",
    ),
):
    return _issue_superset_guest_token(dashboard_id)


@app.post(
    "/api/v1/superset-guest-token",
    dependencies=[Depends(verify_guest_token_access)],
    tags=["Superset Embedded"],
)
def post_superset_guest_token(
    dashboard_id: Optional[str] = Query(
        None,
        description="Embedded Dashboard UUID trong Superset (mặc định dùng SUPERSET_DEFAULT_DASHBOARD_ID)",
    ),
):
    return _issue_superset_guest_token(dashboard_id)


@app.get("/api/v1/revenue", dependencies=[Depends(verify_api_key)], tags=["Gold Marts"])
def get_game_revenue(
    start_date: Optional[date] = Query(None, description="Từ ngày (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="Đến ngày (YYYY-MM-DD)"),
    game_name: Optional[str] = Query(None, description="Lọc theo tên game"),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    return fetch_gold_table(
        "game_revenue_reconciliation_daily", "report_date", start_date, end_date, game_name, limit, offset
    )


@app.get("/api/v1/cohort-roas", dependencies=[Depends(verify_api_key)], tags=["Gold Marts"])
def get_cohort_roas(
    start_date: Optional[date] = Query(None, description="Từ ngày install (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="Đến ngày install (YYYY-MM-DD)"),
    game_name: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    return fetch_gold_table(
        "cohort_roas_d7", "install_date", start_date, end_date, game_name, limit, offset
    )


@app.get("/api/v1/user-daily", dependencies=[Depends(verify_api_key)], tags=["Gold Marts"])
def get_user_daily(
    start_date: Optional[date] = Query(None, description="Từ ngày (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="Đến ngày (YYYY-MM-DD)"),
    game_name: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    return fetch_gold_table(
        "user_daily", "event_date", start_date, end_date, game_name, limit, offset
    )


@app.get("/api/v1/ua-roas", dependencies=[Depends(verify_api_key)], tags=["Gold Marts"])
def get_ua_roas(
    start_date: Optional[date] = Query(None, description="Từ ngày (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="Đến ngày (YYYY-MM-DD)"),
    game_name: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    return fetch_gold_table(
        "ua_roas_daily", "report_date", start_date, end_date, game_name, limit, offset
    )


@app.get("/api/v1/cost-monitoring", dependencies=[Depends(verify_api_key)], tags=["Gold Marts"])
def get_cost_monitoring(
    start_date: Optional[date] = Query(None, description="Từ ngày (YYYY-MM-DD)"),
    end_date: Optional[date] = Query(None, description="Đến ngày (YYYY-MM-DD)"),
    game_name: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
):
    return fetch_gold_table(
        "cost_monitoring", "report_date", start_date, end_date, game_name, limit, offset
    )