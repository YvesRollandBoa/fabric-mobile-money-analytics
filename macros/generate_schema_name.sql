{#
  Par défaut, dbt nomme un schéma personnalisé « <schéma cible>_<schéma> » (ex. gold_staging).
  Cette surcharge utilise le nom tel quel : les modèles staging vont dans « staging »,
  les autres dans le schéma cible du job (« gold »).
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
