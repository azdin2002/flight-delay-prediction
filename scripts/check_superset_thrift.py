import sys

HOST = "spark-thrift"
PORT = 10000
USER = "hadoop"
DATABASE = "flight_delay"
SQL = "SELECT count(*) FROM flight_delay.kpi_airline"
SHOW = "SHOW TABLES IN flight_delay"

results = {}


def report(name, ok, detail=""):
    status = "PASS" if ok else "FAIL"
    line = f"{name}: {status}"
    if detail:
        line += f" - {detail}"
    print(line)
    results[name] = ok


try:
    from pyhive import hive

    conn = hive.Connection(host=HOST, port=PORT, username=USER, database=DATABASE, auth="NONE")
    cur = conn.cursor()
    cur.execute(SQL)
    count = cur.fetchone()[0]
    cur.execute(SHOW)
    tables = cur.fetchall()
    report("pyhive_auth_none", count == 14 and len(tables) == 21, f"count={count} tables={len(tables)}")
    conn.close()
except Exception as exc:
    report("pyhive_auth_none", False, f"{type(exc).__name__}: {exc}")

try:
    from sqlalchemy import create_engine, text

    engine = create_engine(f"hive://{USER}@{HOST}:{PORT}/{DATABASE}?auth=NONE")
    with engine.connect() as connection:
        value = connection.execute(text(SQL)).scalar()
    report("sqlalchemy_auth_none", value == 14, f"count={value}")
    engine.dispose()
except Exception as exc:
    report("sqlalchemy_auth_none", False, f"{type(exc).__name__}: {exc}")

try:
    from sqlalchemy import create_engine, text

    engine = create_engine(f"hive://{USER}@{HOST}:{PORT}/{DATABASE}")
    with engine.connect() as connection:
        value = connection.execute(text(SQL)).scalar()
    report("sqlalchemy_default", value == 14, f"count={value}")
    engine.dispose()
except Exception as exc:
    report("sqlalchemy_default", False, f"{type(exc).__name__}: {exc}")

sys.exit(0 if results.get("pyhive_auth_none") and results.get("sqlalchemy_auth_none") else 1)
