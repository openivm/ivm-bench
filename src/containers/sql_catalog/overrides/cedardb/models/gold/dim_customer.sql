-- catalog-override: CedarDB fills each attribute using the latest non-null value's group.
{% set fill_columns = [
    'tax_id', 'last_name', 'first_name', 'middle_name', 'gender', 'tier', 'dob',
    'address_line1', 'address_line2', 'postal_code', 'city', 'state_province', 'country', 'phone1',
    'phone2', 'phone3', 'primary_email', 'alternate_email', 'local_tax_rate_name', 'local_tax_rate', 'national_tax_rate_name', 'national_tax_rate'
] %}
with s1 as (
    select c.*, p.agency_id, p.credit_rating, p.net_worth
    from {{ ref('customers') }} c
    left join {{ ref('syndicated_prospect') }} p
        on c.first_name = p.first_name
        and c.last_name = p.last_name
        and c.postal_code = p.postal_code
        and c.address_line1 = p.address_line1
        and coalesce(c.address_line2, '') = coalesce(p.address_line2, '')
),
filled as (
    select s1.*,
        {% for column in fill_columns %}
        count({{ column }}) over (
            partition by customer_id
            order by effective_timestamp nulls first, status nulls first, account_id nulls first
            rows between unbounded preceding and current row
        ) as {{ column }}_group{{ ',' if not loop.last }}
        {% endfor %}
    from s1
)
select
    {{ dbt_utils.generate_surrogate_key(['customer_id', "(effective_timestamp at time zone 'UTC')"]) }} as sk_customer_id,
    customer_id,
    max(tax_id) over (partition by customer_id, tax_id_group) as tax_id,
    status,
    max(last_name) over (partition by customer_id, last_name_group) as last_name,
    max(first_name) over (partition by customer_id, first_name_group) as first_name,
    max(middle_name) over (partition by customer_id, middle_name_group) as middleinitial,
    max(gender) over (partition by customer_id, gender_group) as gender,
    max(tier) over (partition by customer_id, tier_group) as tier,
    max(dob) over (partition by customer_id, dob_group) as dob,
    max(address_line1) over (partition by customer_id, address_line1_group) as address_line1,
    max(address_line2) over (partition by customer_id, address_line2_group) as address_line2,
    max(postal_code) over (partition by customer_id, postal_code_group) as postal_code,
    max(city) over (partition by customer_id, city_group) as city,
    max(state_province) over (partition by customer_id, state_province_group) as state_province,
    max(country) over (partition by customer_id, country_group) as country,
    max(phone1) over (partition by customer_id, phone1_group) as phone1,
    max(phone2) over (partition by customer_id, phone2_group) as phone2,
    max(phone3) over (partition by customer_id, phone3_group) as phone3,
    max(primary_email) over (partition by customer_id, primary_email_group) as primary_email,
    max(alternate_email) over (partition by customer_id, alternate_email_group) as alternate_email,
    max(local_tax_rate_name) over (partition by customer_id, local_tax_rate_name_group) as local_tax_rate_name,
    max(local_tax_rate) over (partition by customer_id, local_tax_rate_group) as local_tax_rate,
    max(national_tax_rate_name) over (partition by customer_id, national_tax_rate_name_group) as national_tax_rate_name,
    max(national_tax_rate) over (partition by customer_id, national_tax_rate_group) as national_tax_rate,
    agency_id, credit_rating, net_worth, effective_timestamp, end_timestamp, is_current
from filled
