select id, amount
from {{ ref('tc3_base') }}
where status = 'open'
