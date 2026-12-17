{#
    Keyed hash for PII: sha256(key || normalised value).

    This is pseudonymisation, not anonymisation: the output is still personal data.
    Low-entropy values (phone numbers) are brute-forceable by anyone holding the key,
    so PII_SALT is treated as a credential: CI / prod inject it, and the dev default is
    labelled as not secret.

    The key is compiled into the SQL, so a model using this macro must NOT be a view
    (a view would store the key in its definition). See stg_jaffle_shop__customers.
#}
{% macro pseudonymise(column_name) -%}
    case
        when {{ column_name }} is null then null
        else sha256(
            '{{ env_var("PII_SALT", "dev-only-not-secret") }}'
            || lower(trim({{ column_name }}))
        )
    end
{%- endmacro %}
