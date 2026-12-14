with src as (
    select id, amount from {{ ref('tc2_base') }}
)
select id, amount from src
