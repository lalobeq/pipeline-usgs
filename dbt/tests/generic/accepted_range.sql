{#
    Fails for every row where the column is outside [min_value, max_value]. Nulls pass: combine
    with not_null when the column is required. Written here instead of adding the dbt_utils
    package for a single test.
#}
{% test accepted_range(model, column_name, min_value, max_value) %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} < {{ min_value }}
   or {{ column_name }} > {{ max_value }}

{% endtest %}
