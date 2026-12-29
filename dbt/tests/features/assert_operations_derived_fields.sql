-- Fails for each computed operations field that is missing or does not follow from the value of its control in the same hospital-window: any_event is 1
-- when the count of C069 is above 0, else 0; owner_system_size_log is the natural log of the system size C060.03; is_system_member is 1 when that size is
-- above 1, else 0. Each is null when the value is null. Fails too for a system size below 1, because a hospital always counts itself.
with

parents as (
    select
        alignment_key,
        spine_key,
        measure_control,
        value_number
    from {{ ref('int_spine_operations_measures') }}
    where
        measure_control in ('C060.03', 'C069')
        and field = 'value'
),

expected as (
    select
        spine_key,
        measure_control,
        'any_event' as field,
        case when value_number > 0 then 1 when value_number is not null then 0 end::double as expected_value
    from parents
    where measure_control = 'C069'
    union all
    select
        spine_key,
        measure_control,
        'owner_system_size_log' as field,
        case when value_number >= 1 then ln(value_number) end as expected_value
    from parents
    where measure_control = 'C060.03'
    union all
    select
        spine_key,
        measure_control,
        'is_system_member' as field,
        case when value_number > 1 then 1 when value_number is not null then 0 end::double as expected_value
    from parents
    where measure_control = 'C060.03'
)

select
    expected.spine_key || ':' || expected.measure_control || ':' || expected.field as row_key,
    case
        when derived.alignment_key is null then 'computed row missing'
        else 'computed value differs from the value of the control'
    end as failure
from expected
left join {{ ref('int_spine_operations_measures') }} as derived
    on
        expected.spine_key = derived.spine_key
        and expected.measure_control = derived.measure_control
        and expected.field = derived.field
where
    derived.alignment_key is null
    or derived.value_number is distinct from expected.expected_value
union all
select
    alignment_key as row_key,
    'system size below 1' as failure
from parents
where
    measure_control = 'C060.03'
    and value_number < 1
