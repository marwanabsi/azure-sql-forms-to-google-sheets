from prefect_sqlalchemy import SqlAlchemyConnector


SUBMISSIONS_QUERY = """
SELECT TOP (5)
    fs.id,
    fs.form_id,
    fs.form_data,
    fs.meta_data,
    fs.created_at
FROM website.form_submissions fs
WHERE fs.form_id = 1
ORDER BY fs.id DESC;
"""


ANSWERS_QUERY = """
SELECT TOP (100)
    fqs.form_submission_id,
    fqs.question_id,
    fqs.label,
    fqs.value
FROM website.form_question_submissions fqs
INNER JOIN website.form_submissions fs
    ON fs.id = fqs.form_submission_id
WHERE fs.form_id = 1
ORDER BY
    fqs.form_submission_id DESC,
    fqs.question_id;
"""


with SqlAlchemyConnector.load("gsg-azure-sql") as database:

    print("\n==============================")
    print("LATEST SUBMISSIONS")
    print("==============================\n")

    submissions = database.fetch_all(SUBMISSIONS_QUERY)

    for row in submissions:
        print(row)
        print("--------------------------------")


    print("\n==============================")
    print("LATEST ANSWERS")
    print("==============================\n")

    answers = database.fetch_all(ANSWERS_QUERY)

    for row in answers:
        print(row)