###helm show values oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron > helm/values.cron.yaml
az login
az acr login --name bestsecretdockerregistry


helm uninstall dbt-osa-daily-retry-v2 -n osa-prod


helm upgrade dbt-osa-daily-retry-v2 oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values build-retry/values.cron.retry.yaml
