from prefect_sqlalchemy import SqlAlchemyConnector


QUERY = """
SELECT TOP (10)
    id,
    name,
    slug,
    type,
    status
FROM website.forms
ORDER BY id DESC;
"""


with SqlAlchemyConnector.load("gsg-azure-sql") as database:
    rows = database.fetch_all(QUERY)

    print("\nConnected successfully.\n")

    for row in rows:
        print(row)