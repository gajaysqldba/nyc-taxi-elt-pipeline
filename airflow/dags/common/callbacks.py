from airflow.providers.slack.notifications.slack import SlackNotifier
from airflow.providers.smtp.notifications.smtp import SmtpNotifier

SLACK_CHANNEL = "#dataengineering"
ALERT_EMAIL = "gajaysqldba@gmail.com"


def get_failure_notifiers():
    return [
        SlackNotifier(
            slack_conn_id="slack_default",
            channel=SLACK_CHANNEL,
            text=(
                ":red_circle: *Airflow Task Failed*\n"
                "*DAG:* `{{ dag.dag_id }}`\n"
                "*Task:* `{{ ti.task_id }}`\n"
                "*Logical Date:* `{{ ds }}`"
            ),
        ),
        SmtpNotifier(
            smtp_conn_id="smtp_default",
            from_email=ALERT_EMAIL,
            to=ALERT_EMAIL,
            subject="[Airflow Alert] {{ dag.dag_id }}.{{ ti.task_id }} Failed",
            html_content="""
                <h3>Airflow Task Failure Alert</h3>
                <p><b>DAG:</b> {{ dag.dag_id }}</p>
                <p><b>Task:</b> {{ ti.task_id }}</p>
                <p><b>Logical Date:</b> {{ ds }}</p>
            """,
        ),
    ]