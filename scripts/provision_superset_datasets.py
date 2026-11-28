import os

from flask import g

from superset.app import create_app

TABLES = [
    "kpi_airline",
    "kpi_airport",
    "kpi_monthly",
    "kpi_hour",
    "kpi_causes",
    "model_comparison",
    "model_confusion",
    "model_feature_importance",
    "kpi_model_airline_month",
]

app = create_app()
with app.app_context():
    from superset import db
    from superset.commands.dataset.create import CreateDatasetCommand
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database

    g.user = app.appbuilder.sm.find_user(username=os.environ["SUPERSET_ADMIN_USER"])
    if g.user is None:
        raise SystemExit("admin user not found")

    database = db.session.query(Database).filter_by(database_name="Apache Hive").one()

    for name in TABLES:
        dataset = (
            db.session.query(SqlaTable)
            .filter_by(table_name=name, schema="flight_delay", database_id=database.id)
            .first()
        )
        if dataset is not None:
            print(name + ": exists")
        else:
            dataset = CreateDatasetCommand(
                {
                    "database": database.id,
                    "schema": "flight_delay",
                    "table_name": name,
                    "owners": [g.user.id],
                }
            ).run()
            print(name + ": created")
            dataset.fetch_metadata()
            db.session.commit()

        print(
            "DATASET id="
            + str(dataset.id)
            + " table_name="
            + str(dataset.table_name)
            + " columns="
            + str(len(dataset.columns))
            + " metrics="
            + str(len(dataset.metrics))
        )
