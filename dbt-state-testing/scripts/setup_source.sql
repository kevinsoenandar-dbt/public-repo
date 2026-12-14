-- Run ONCE. Never modify this table afterwards: upstream data changes are not
-- column-aware and would force rebuilds, which would invalidate the tests.
create schema if not exists state_testing_raw;

create or replace table state_testing_raw.orders (
    id int,
    amount int,
    status varchar,
    region varchar
);

insert into state_testing_raw.orders values
    (1, 100, 'open',   'emea'),
    (2, 200, 'closed', 'amer'),
    (3, 300, 'open',   'apac');
