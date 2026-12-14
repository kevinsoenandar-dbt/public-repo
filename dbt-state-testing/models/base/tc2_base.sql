select id, amount, status, region from {{ source('state_testing_raw', 'orders') }}
