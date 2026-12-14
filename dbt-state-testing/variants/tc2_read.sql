select id, amount + 1 as amount, status, region from {{ source('state_testing_raw', 'orders') }}
