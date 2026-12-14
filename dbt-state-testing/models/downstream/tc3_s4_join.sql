select a.id, a.amount, d.region_name
from {{ ref('tc3_base') }} a
join {{ ref('dim_region') }} d on a.region = d.region
