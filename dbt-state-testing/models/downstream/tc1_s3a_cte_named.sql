with src as (
    select id, amount from {{ ref('tc1_base') }}
)
select id, amount from src
