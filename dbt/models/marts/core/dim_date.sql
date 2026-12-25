with spine as (

    select '2025-01-01'::date + n as date_day
    from generate_series(0, '2027-12-31'::date - '2025-01-01'::date) as n

)

select
    date_day,
    extract(year from date_day)::int as calendar_year,
    extract(quarter from date_day)::int as calendar_quarter,
    extract(month from date_day)::int as calendar_month,
    to_char(date_day, 'YYYY-MM') as month_key,
    to_char(date_day, 'Mon YYYY') as month_label,
    date_trunc('week', date_day)::date as week_start,
    extract(isodow from date_day)::int as iso_day_of_week,
    to_char(date_day, 'Dy') as day_name,
    extract(isodow from date_day) in (5, 6) as is_weekend_eg_sa,
    extract(isodow from date_day) in (6, 7) as is_weekend_ae,
    date_day = (date_trunc('month', date_day) + interval '1 month - 1 day')::date as is_month_end
from spine
