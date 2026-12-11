-- catalog-override: CedarDB requires committing the CTAS before renaming a preexisting table.
{% materialization table, adapter='postgres' %}
    {% set intermediate = make_intermediate_relation(this) %}
    {% call statement('clear_intermediate') %}
        DROP TABLE IF EXISTS {{ intermediate }}
    {% endcall %}
    {% do adapter.commit() %}
    {% call statement('main') %}
        CREATE TABLE {{ intermediate }} AS {{ sql }}
    {% endcall %}
    {% do adapter.commit() %}

    {% call statement('drop_previous') %}
        DROP TABLE IF EXISTS {{ this }}
    {% endcall %}
    {% call statement('promote') %}
        ALTER TABLE {{ intermediate }} RENAME TO {{ adapter.quote(this.identifier) }}
    {% endcall %}
    {% do adapter.commit() %}
    {{ return({'relations': [this.incorporate(type='table')]}) }}
{% endmaterialization %}
