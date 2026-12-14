select amount, id, status, region from {{ source('state_testing_raw', 'orders') }}
