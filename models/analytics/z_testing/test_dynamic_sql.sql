


select *
     , row_number() over (order by table_name, partition_column) as rn
from (
      select table_name
           , partition_column
      from bigquery.ga_external_data.onsite_starburst_schema_doc_final
      where partition_column != '-'
      group by 1,2
) 