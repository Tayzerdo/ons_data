{#
    Analytical entity key shared by generation and production plant models, so
    both sources build identical keys for the same plant.

    | Identifier availability | Key                                      |
    | ONS + ANEEL (CEG)       | ONS id + '_' + CEG                       |
    | ONS only                | ONS id + '_' + normalized plant name     |
    | CEG only                | CEG + '_' + normalized plant name        |
    | Neither                 | normalized plant name                    |

    Inputs must already be cleaned (clean_id) and the name lowercased/trimmed.
#}
{% macro entity_key(id_ons, id_aneel, plant_name) -%}
    CASE
        WHEN {{ id_ons }} IS NOT NULL AND {{ id_aneel }} IS NOT NULL
            THEN concat({{ id_ons }}, '_', {{ id_aneel }})
        WHEN {{ id_ons }} IS NOT NULL
            THEN concat({{ id_ons }}, '_', replace({{ plant_name }}, ' ', ''))
        WHEN {{ id_aneel }} IS NOT NULL
            THEN concat({{ id_aneel }}, '_', replace({{ plant_name }}, ' ', ''))
        ELSE replace({{ plant_name }}, ' ', '')
    END
{%- endmacro %}
