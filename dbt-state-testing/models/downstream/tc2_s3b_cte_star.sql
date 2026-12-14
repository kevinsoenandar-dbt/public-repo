with src as (
    select * from {{ ref('tc2_base') }}
)
select id, amount from src
