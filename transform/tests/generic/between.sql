{# Fails on nulls too. #}
{% test between(model, column_name, min, max) %}
select *
from {{ model }}
where ({{ column_name }} between {{ min }} and {{ max }}) is not true
{% endtest %}
