from prefect.blocks.system import Secret
from prefect_sqlalchemy import SqlAlchemyConnector
import json
Secret.load("gsg-google-service-account"); print("google secret block: ok")
s = Secret.load("gsg-smtp").get(); s = json.loads(s) if isinstance(s, str) else s; print("smtp block: ok, host =", s.get("host"))
with SqlAlchemyConnector.load("gsg-azure-sql") as db:
    print("sql select 1 ->", db.fetch_one("SELECT 1"))
