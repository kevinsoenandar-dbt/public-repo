with src as (
    select * from {{ ref('tc1_base') }}
)
select id, amount from src
