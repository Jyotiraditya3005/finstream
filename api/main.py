"""
FinStream — FastAPI Serving Layer with JWT Authentication + RBAC
Roles: reader / analyst / admin — enforced via JWT claims on every endpoint.
"""
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta
from functools import lru_cache
from typing import Optional, List

import snowflake.connector
from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel
from pydantic_settings import BaseSettings

logger = logging.getLogger("finstream.api")

# ──────────────────────────────────────────────
# SETTINGS
# ──────────────────────────────────────────────
class Settings(BaseSettings):
    snowflake_account:   str = os.getenv("SNOWFLAKE_ACCOUNT", "")
    snowflake_user:      str = os.getenv("SNOWFLAKE_USER", "")
    snowflake_password:  str = os.getenv("SNOWFLAKE_PASSWORD", "")
    snowflake_database:  str = os.getenv("SNOWFLAKE_DATABASE", "FINSTREAM")
    snowflake_schema:    str = os.getenv("SNOWFLAKE_SCHEMA", "GOLD")
    snowflake_warehouse: str = os.getenv("SNOWFLAKE_WAREHOUSE", "FINSTREAM_WH")
    snowflake_role:      str = os.getenv("SNOWFLAKE_ROLE", "FINSTREAM_READER")
    delta_lake_path:     str = os.getenv("DELTA_LAKE_PATH", "/opt/delta-lake")
    jwt_secret:          str = os.getenv("JWT_SECRET", "finstream-dev-secret-change-in-prod")
    jwt_algorithm:       str = "HS256"
    jwt_expire_minutes:  int = 60
    api_version:         str = "1.0.0"
    class Config:
        env_file = ".env"

@lru_cache()
def get_settings() -> Settings:
    return Settings()

# ──────────────────────────────────────────────
# JWT + RBAC
# ──────────────────────────────────────────────
pwd_context   = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")

USERS_DB = {
    "admin":   {"hashed_password": pwd_context.hash("finstream-admin"),   "role": "admin"},
    "analyst": {"hashed_password": pwd_context.hash("finstream-analyst"), "role": "analyst"},
    "reader":  {"hashed_password": pwd_context.hash("finstream-reader"),  "role": "reader"},
}

ROLE_PERMISSIONS = {
    "reader":  ["metrics:read"],
    "analyst": ["metrics:read", "risk:read", "pipeline:read"],
    "admin":   ["metrics:read", "risk:read", "pipeline:read", "admin:all"],
}

class TokenResponse(BaseModel):
    access_token: str
    token_type:   str = "bearer"
    role:         str
    expires_in:   int

class TokenData(BaseModel):
    username:    Optional[str] = None
    role:        Optional[str] = None
    permissions: List[str]     = []

def create_access_token(data: dict, settings: Settings) -> str:
    payload = {**data, "exp": datetime.utcnow() + timedelta(minutes=settings.jwt_expire_minutes),
               "iat": datetime.utcnow()}
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)

async def get_current_user(token: str = Depends(oauth2_scheme),
                           settings: Settings = Depends(get_settings)) -> TokenData:
    exc = HTTPException(status_code=401, detail="Invalid or expired token",
                        headers={"WWW-Authenticate": "Bearer"})
    try:
        payload  = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
        username = payload.get("sub")
        role     = payload.get("role")
        if not username:
            raise exc
        return TokenData(username=username, role=role,
                         permissions=ROLE_PERMISSIONS.get(role, []))
    except JWTError:
        raise exc

def require_permission(permission: str):
    async def checker(user: TokenData = Depends(get_current_user)):
        if permission not in user.permissions:
            raise HTTPException(status_code=403,
                detail=f"Role '{user.role}' lacks permission '{permission}'")
        return user
    return checker

# ──────────────────────────────────────────────
# SNOWFLAKE
# ──────────────────────────────────────────────
class SnowflakePool:
    _conn = None
    @classmethod
    def get_connection(cls, s: Settings):
        if cls._conn is None or cls._conn.is_closed():
            cls._conn = snowflake.connector.connect(
                account=s.snowflake_account, user=s.snowflake_user,
                password=s.snowflake_password, database=s.snowflake_database,
                schema=s.snowflake_schema, warehouse=s.snowflake_warehouse,
                role=s.snowflake_role, session_parameters={"QUERY_TAG": "finstream-api"})
        return cls._conn
    @classmethod
    def execute(cls, sql: str, params: tuple = (), settings=None) -> list:
        conn   = cls.get_connection(settings or get_settings())
        cursor = conn.cursor()
        try:
            cursor.execute(sql, params)
            cols = [c[0].lower() for c in cursor.description]
            return [dict(zip(cols, row)) for row in cursor.fetchall()]
        finally:
            cursor.close()

# ──────────────────────────────────────────────
# MODELS
# ──────────────────────────────────────────────
class HealthResponse(BaseModel):
    status: str
    version: str
    timestamp: str
    services: dict


class DailyMetrics(BaseModel):
    account_id: str
    summary_date: date
    transaction_count: int

    total_volume_usd: float
    avg_transaction_usd: float
    max_transaction_usd: float

    purchase_count: int
    transfer_count: int
    withdrawal_count: int

    avg_risk_score: float
    max_risk_score: float
    elevated_risk_count: int

    critical_risk_count: int
    elevated_risk_volume_usd: float

    unique_merchants: int
    unique_countries: int
    weekend_txn_count: int

    txn_velocity_per_hour: float
    gold_loaded_at: Optional[datetime]

class RiskSummary(BaseModel):
    account_id: str
    risk_tier: str
    avg_composite_score: float

    critical_txn_count: int
    high_risk_volume_usd: float

    last_critical_txn_ts: Optional[datetime]
    assessment_date: date

class PipelineHealth(BaseModel):
    component: str
    status: str
    last_record_ts: Optional[str]

    lag_minutes: Optional[float]
    record_count: Optional[int]
    details: Optional[dict]

# ──────────────────────────────────────────────
# APP
# ──────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    logging.basicConfig(level=logging.INFO)
    logger.info("FinStream API starting")
    yield

app = FastAPI(title="FinStream API", version="1.0.0", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1000)
app.add_middleware(CORSMiddleware, allow_origins=["*"],
                   allow_methods=["GET","POST"], allow_headers=["*"])

@app.middleware("http")
async def timing(request, call_next):
    t = time.perf_counter()
    r = await call_next(request)
    r.headers["X-Response-Time-Ms"] = f"{(time.perf_counter()-t)*1000:.2f}"
    return r

# ── AUTH ─────────────────────────────────────
@app.post("/auth/token", response_model=TokenResponse, tags=["auth"])
async def login(form: OAuth2PasswordRequestForm = Depends(),
                settings: Settings = Depends(get_settings)):
    user = USERS_DB.get(form.username)
    if not user or not pwd_context.verify(form.password, user["hashed_password"]):
        raise HTTPException(status_code=401, detail="Incorrect credentials",
                            headers={"WWW-Authenticate": "Bearer"})
    token = create_access_token({"sub": form.username, "role": user["role"]}, settings)
    return TokenResponse(access_token=token, role=user["role"],
                         expires_in=settings.jwt_expire_minutes * 60)

@app.get("/auth/me", tags=["auth"])
async def me(user: TokenData = Depends(get_current_user)):
    return {"username": user.username, "role": user.role, "permissions": user.permissions}

# ── PUBLIC ───────────────────────────────────
@app.get("/health", response_model=HealthResponse, tags=["ops"])
async def health(settings: Settings = Depends(get_settings)):
    services = {}
    try:
        SnowflakePool.execute("SELECT 1", settings=settings)
        services["snowflake"] = "healthy"
    except Exception as e:
        services["snowflake"] = f"unhealthy: {e}"
    import pathlib
    services["delta_lake"] = (
        "healthy" if (pathlib.Path(settings.delta_lake_path)/"bronze"/"transactions").exists()
        else "degraded")
    overall = "healthy" if all("healthy" in v for v in services.values()) else "degraded"
    return HealthResponse(status=overall, version=settings.api_version,
                          timestamp=datetime.utcnow().isoformat(), services=services)

# ── PROTECTED ────────────────────────────────
@app.get("/metrics/account/{account_id}/daily",
         response_model=list[DailyMetrics], tags=["metrics"])
async def account_metrics(account_id: str, days: int = Query(7, ge=1, le=90),
                          settings: Settings = Depends(get_settings),
                          user: TokenData = Depends(require_permission("metrics:read"))):
    try:
        rows = SnowflakePool.execute("""
            SELECT account_id, summary_date, transaction_count, total_volume_usd,
                   avg_transaction_usd, max_transaction_usd, purchase_count,
                   transfer_count, withdrawal_count, avg_risk_score, max_risk_score,
                   elevated_risk_count, critical_risk_count, elevated_risk_volume_usd,
                   unique_merchants, unique_countries, weekend_txn_count,
                   txn_velocity_per_hour, gold_loaded_at
            FROM GOLD.DAILY_TRANSACTION_SUMMARY
            WHERE account_id=%s AND summary_date>=DATEADD('day',-%s,CURRENT_DATE())
            ORDER BY summary_date DESC""", (account_id, days), settings)
    except Exception:
        raise HTTPException(503, "Data warehouse unavailable")
    if not rows:
        raise HTTPException(404, f"No data for {account_id}")
    return rows

@app.get("/metrics/risk/accounts", response_model=list[RiskSummary], tags=["risk"])
async def risk_accounts(min_risk_tier: str = Query("HIGH", pattern="^(LOW|MEDIUM|HIGH|CRITICAL)$"),
                        limit: int = Query(100, ge=1, le=1000),
                        settings: Settings = Depends(get_settings),
                        user: TokenData = Depends(require_permission("risk:read"))):
    tier_order = {"LOW":1,"MEDIUM":2,"HIGH":3,"CRITICAL":4}
    try:
        return SnowflakePool.execute("""
            SELECT account_id, risk_tier, avg_composite_score, critical_txn_count,
                   high_risk_volume_usd, last_critical_txn_ts, assessment_date
            FROM GOLD.RISK_DASHBOARD
            WHERE CASE risk_tier WHEN 'LOW' THEN 1 WHEN 'MEDIUM' THEN 2
                                 WHEN 'HIGH' THEN 3 WHEN 'CRITICAL' THEN 4 END >= %s
            ORDER BY avg_composite_score DESC LIMIT %s""",
            (tier_order[min_risk_tier], limit), settings)
    except Exception:
        raise HTTPException(503, "Data warehouse unavailable")

@app.get("/pipeline/health", response_model=list[PipelineHealth], tags=["ops"])
async def pipeline_health(settings: Settings = Depends(get_settings),
                          user: TokenData = Depends(require_permission("pipeline:read"))):
    results = []
    for component, table, ts_col in [
        ("bronze","BRONZE.RAW_TRANSACTIONS","ingestion_dt"),
        ("silver","SILVER.SILVER_TRANSACTIONS","silver_loaded_at"),
        ("gold","GOLD.DAILY_TRANSACTION_SUMMARY","gold_loaded_at"),
    ]:
        try:
            rows = SnowflakePool.execute(
                f"SELECT MAX({ts_col}) AS ts, COUNT(*) AS cnt, "
                f"DATEDIFF('minute',MAX({ts_col}),CURRENT_TIMESTAMP()) AS lag "
                f"FROM {table}", settings=settings)
            r = rows[0] if rows else {}
            results.append(PipelineHealth(component=component,
                status="healthy" if (r.get("lag") or 999)<30 else "stale",
                last_record_ts=str(r.get("ts")), lag_minutes=r.get("lag"),
                record_count=r.get("cnt")))
        except Exception as e:
            results.append(PipelineHealth(component=component, status="error",
                                          details={"error": str(e)}))
    return results

@app.get("/metrics/summary/global", tags=["metrics"])
async def global_summary(days: int = Query(1, ge=1, le=30),
                         settings: Settings = Depends(get_settings),
                         user: TokenData = Depends(require_permission("metrics:read"))):
    try:
        rows = SnowflakePool.execute("""
            SELECT SUM(transaction_count) AS total_transactions,
                   SUM(total_volume_usd) AS total_volume_usd,
                   AVG(avg_risk_score) AS global_avg_risk_score,
                   SUM(critical_risk_count) AS total_critical_transactions,
                   SUM(elevated_risk_volume_usd) AS total_at_risk_volume_usd,
                   COUNT(DISTINCT account_id) AS active_accounts,
                   MAX(gold_loaded_at) AS last_updated
            FROM GOLD.DAILY_TRANSACTION_SUMMARY
            WHERE summary_date>=DATEADD('day',-%s,CURRENT_DATE())""", (days,), settings)
        return rows[0] if rows else {}
    except Exception:
        raise HTTPException(503, "Data warehouse unavailable")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, workers=4)
