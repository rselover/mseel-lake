{# Upper-case letters and digits only: 'MIP 3H', 'MIP_3H' and 'MIP-3H' all become 'MIP3H'. #}
{% macro norm_name(expr) -%}
    upper(regexp_replace({{ expr }}, '[^A-Za-z0-9]', '', 'g'))
{%- endmacro %}

{# First 10 digits of a West Virginia API/UWI number, whatever its punctuation; null otherwise. #}
{% macro api10(expr) -%}
    case
        when regexp_replace({{ expr }}, '[^0-9]', '', 'g') like '47%'
         and length(regexp_replace({{ expr }}, '[^0-9]', '', 'g')) >= 10
        then left(regexp_replace({{ expr }}, '[^0-9]', '', 'g'), 10)
    end
{%- endmacro %}

{# Parse a number written with thousands separators ('1,351.31'); null if not a number. #}
{% macro to_number(expr) -%}
    try_cast(replace(trim({{ expr }}), ',', '') as double)
{%- endmacro %}
