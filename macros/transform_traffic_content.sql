{% macro transform_traffic_content(column_name) %}

    case when {{ column_name }} like '%g-g-f%'      	then replace( {{ column_name }} , 'g-g-f'     , 'g-f'  )
    	 when {{ column_name }} like '%e-headline%' 	then replace( {{ column_name }} , 'e-headline', 'e-hl' )
    	 when regexp_like( {{ column_name }} ,'img\d+') then replace( {{ column_name }} , 'img'       , 'img_' )
    	 when {{ column_name }} like '%p-'          	then replace( {{ column_name }} , 'p-'        , 'p-%'  )
         else {{ column_name }}
    end
{% endmacro %}