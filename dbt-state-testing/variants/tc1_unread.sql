select id, amount, region, status from {{ source('state_testing_raw', 'orders') }}
