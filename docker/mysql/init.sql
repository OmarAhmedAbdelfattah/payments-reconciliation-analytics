create table if not exists merchants (
    merchant_id      varchar(16)  not null primary key,
    legal_name       varchar(200) not null,
    category         varchar(40)  not null,
    country          char(2)      not null,
    currency         char(3)      not null,
    pricing_tier     varchar(20)  not null,
    mdr_bps          int          not null,
    fixed_fee_minor  int          not null,
    risk_level       varchar(10)  not null,
    status           varchar(20)  not null,
    onboarded_at     date         not null,
    created_at       datetime     not null,
    updated_at       datetime     not null,
    key idx_merchants_updated_at (updated_at)
);
