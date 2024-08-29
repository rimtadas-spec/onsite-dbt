###helm show values oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron > helm/values.cron.yaml
az login
az acr login --name bestsecretdockerregistry

helm upgrade dbt-osa-daily oci://bestsecretdockerregistry.azurecr.io/helm/infrastructure/best-secret-cron \
    --install \
    --namespace prc-optimize-prod \
    --values helm/values.cron.yaml
