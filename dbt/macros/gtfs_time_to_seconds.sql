{#
    GTFS time 'HH:MM:SS' -> seconds after midnight of the service day.
    Hours may go past 24 (trips after midnight belong to the day before), so the
    value cannot be cast to time: 25:10:00 -> 90600.
#}
{% macro gtfs_time_to_seconds(column) -%}
    (
        split_part({{ column }}, ':', 1)::int * 3600
        + split_part({{ column }}, ':', 2)::int * 60
        + split_part({{ column }}, ':', 3)::int
    )
{%- endmacro %}
