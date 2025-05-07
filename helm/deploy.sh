###helm show values oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron > helm/values.cron.yaml
az login
az acr login --name bestsecretdockerregistry

helm upgrade dbt-osa-daily oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.cron.yaml



# Helm upgrade for the first CronJob
helm upgrade dbt-osa-daily oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.cron.yaml \
    --set cronJob.name=dbt-osa-daily

# Helm upgrade for the second CronJob
helm upgrade dbt-osa-daily-once oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace osa-prod \
    --values helm/values.cron.yaml \
    --set cronJob.name=dbt-osa-daily-once
