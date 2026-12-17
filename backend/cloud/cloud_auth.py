import os
from databricks.sdk.core import Config, oauth_service_principal

def credential_provider():
    config = Config(
        host="https://" + os.environ["DATABRICKS_SERVER_HOSTNAME"],
        client_id=os.environ["DATABRICKS_CLIENT_ID"],
        client_secret=os.environ["DATABRICKS_CLIENT_SECRET"],
        auth_type="oauth-m2m",
        scopes="sql:restricted-query"
    )

    return oauth_service_principal(config)
