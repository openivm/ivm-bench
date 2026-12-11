-- catalog-override: CedarDB creates native MVs once and explicitly refreshes them on later batches.
{% materialization materialized_view, adapter='postgres' %}
    {% call statement('main') %}
        {% if load_cached_relation(this) is none %}
            CREATE MATERIALIZED VIEW {{ this }} AS {{ sql }}
        {% else %}
            REFRESH MATERIALIZED VIEW {{ this }}
        {% endif %}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [this.incorporate(type='materialized_view')]}) }}
{% endmaterialization %}
