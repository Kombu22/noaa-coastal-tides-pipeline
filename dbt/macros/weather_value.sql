{% macro weather_value(field) -%}
    {% if target.type == 'redshift' %}
        payload.{{ field }}::decimal(12, 4)
    {% else %}
        (payload ->> '{{ field }}')::decimal(12, 4)
    {% endif %}
{%- endmacro %}
