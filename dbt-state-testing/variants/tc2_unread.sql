select id, amount, upper(status) as status, region from {{ source('state_testing_raw', 'orders') }}
