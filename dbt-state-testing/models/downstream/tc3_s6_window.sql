select id, amount, row_number() over (partition by region order by amount) as rn
from {{ ref('tc3_base') }}
