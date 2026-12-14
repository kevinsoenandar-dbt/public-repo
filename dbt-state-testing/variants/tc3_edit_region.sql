select id, amount, status, upper(region) as region from {{ source('state_testing_raw', 'orders') }}
