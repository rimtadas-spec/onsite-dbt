###helm show values oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron > helm/values.cron.yaml
az login
az acr login --name bestsecretdockerregistry



helm upgrade dbt-osa-daily-once oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.dbt-osa-daily-once.yaml



helm upgrade dbt-osa-test oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.dbt-osa-test.yaml


helm upgrade dbt-osa-daily-many oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.dbt-osa-daily-many.yaml

helm upgrade dbt-osa-daily oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.cron.yaml


helm upgrade dbt-osa-daily-many oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.cron.yaml



helm upgrade dbt-osa-bq1 oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.dbt-osa-bq1.yaml