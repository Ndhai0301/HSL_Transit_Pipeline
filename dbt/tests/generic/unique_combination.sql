{#
    Fails for every combination of `columns` that appears more than once,
    i.e. checks that the columns together are a key of the model.
    Usage (model level): data_tests: [{unique_combination: {arguments: {columns: [a, b]}}}]
#}
{% test unique_combination(model, columns) %}

select
    {{ columns | join(', ') }},
    count(*) as n_rows
from {{ model }}
group by {{ columns | join(', ') }}
having count(*) > 1

{% endtest %}