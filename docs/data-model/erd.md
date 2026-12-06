# Data Model ERD

This diagram is the repo-native ERD for the Global Retail Analytics dimensional
model, rendered as Mermaid in Cursor and GitHub. It is the only ERD file, so
there is one diagram to keep in step with the dbt models.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : "date_key"
    DIM_DATE ||--o{ FACT_RETURNS : "date_key"
    DIM_DATE ||--o{ FACT_INVENTORY_SNAPSHOT : "snapshot_date_key"
    DIM_DATE ||--o{ FACT_CUSTOMER_SESSION : "session_date_key"
    DIM_DATE ||--o{ LOYALTY_PURCHASE_DAILY : "date_key"
    DIM_DATE ||--o{ LOYALTY_REFUNDS_DAILY : "date_key"

    DIM_STORE ||--o{ FACT_SALES : "store_key"
    DIM_STORE ||--o{ FACT_RETURNS : "store_key"
    DIM_STORE ||--o{ FACT_INVENTORY_SNAPSHOT : "store_key"

    DIM_PRODUCT ||--o{ FACT_SALES : "product_key"
    DIM_PRODUCT ||--o{ FACT_RETURNS : "product_key"
    DIM_PRODUCT ||--o{ FACT_INVENTORY_SNAPSHOT : "product_key"

    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_key"
    DIM_CUSTOMER ||--o{ FACT_CUSTOMER_SESSION : "customer_key"
    DIM_CUSTOMER ||--o{ IDENTITY_GRAPH : "customer_key"

    DIM_DATE {
      int date_key PK
      date full_date
      tinyint day_of_week
      tinyint month_number
      tinyint quarter
      smallint fiscal_year
      boolean is_weekend
      boolean is_public_holiday
    }

    DIM_STORE {
      int store_key PK
      varchar store_id UK
      varchar store_name
      varchar store_type
      varchar city
      char country_code
      varchar region
      boolean is_active
    }

    DIM_PRODUCT {
      int product_key PK
      varchar product_id
      varchar sku
      varchar product_name
      varchar brand
      varchar category_l1
      varchar category_l2
      decimal unit_cost
      varchar supplier_id
      date effective_from
      date effective_to
      boolean is_current
      char record_hash
    }

    DIM_CUSTOMER {
      int customer_key PK
      varchar loyalty_id
      char email_hashed
      varchar loyalty_tier
      varchar rfm_segment
      decimal churn_risk_score
      decimal total_lifetime_value
      decimal sales_before_refunds
      decimal recognized_refund_amount
      decimal refund_adjusted_spend
      bigint purchase_frequency
      date last_purchase_date
      varchar finance_release_id
      int finance_coverage_through_date_key
      timestamp finance_published_at
      boolean marketing_consent
      boolean analytics_consent
      timestamp last_updated_at
    }

    IDENTITY_GRAPH {
      varchar identifier_type PK
      varchar identifier_value PK
      int customer_key FK
      decimal confidence_score
      varchar resolution_method
    }

    FACT_SALES {
      int date_key FK
      int product_key FK
      varchar product_id
      int store_key FK
      int customer_key FK
      varchar loyalty_id
      varchar transaction_id PK
      tinyint line_item_number PK
      int quantity_sold
      decimal gross_revenue
      decimal net_revenue
      decimal gross_margin
      boolean is_voided
      varchar line_status
      varchar transaction_status
      timestamp voided_at
      varchar void_reason
      timestamp source_updated_at
    }

    FACT_RETURNS {
      int date_key FK
      int product_key FK
      varchar product_id
      int store_key FK
      int original_date_key
      varchar return_id PK
      int return_line_number PK
      varchar original_transaction_id
      varchar original_loyalty_id
      int original_line_item_number
      int quantity_returned
      decimal refund_amount
      varchar return_status
      varchar eligibility_status
      boolean is_refund_recognized
      varchar reason_code
      timestamp processed_at
    }

    LOYALTY_PURCHASE_DAILY {
      int date_key PK,FK
      varchar loyalty_id PK
      bigint transaction_count
      bigint units_sold
      decimal gross_revenue
      decimal net_revenue
      decimal gross_margin
    }

    LOYALTY_REFUNDS_DAILY {
      int date_key PK,FK
      varchar loyalty_id PK
      bigint refund_transaction_count
      bigint units_returned
      decimal refund_amount
    }

    POS_FINANCIAL_PUBLICATION {
      varchar finance_release_id PK
      varchar source_delivery_id
      int coverage_through_date_key
      int last_purchase_date_key
      timestamp published_at
    }

    FACT_INVENTORY_SNAPSHOT {
      int snapshot_date_key PK,FK
      tinyint snapshot_hour PK
      int product_key FK
      varchar product_id PK
      int store_key PK,FK
      int qty_delta_hour
      bigint movement_event_count
      int quantity_on_hand
      int quantity_available
      boolean is_estimated
    }

    FACT_CUSTOMER_SESSION {
      varchar session_id PK
      int session_date_key FK
      int customer_key FK
      varchar client_id
      int session_duration_seconds
      int page_view_count
      int product_view_count
      int add_to_cart_count
      boolean converted
      varchar order_id
      tinyint funnel_depth
      varchar platform
    }
```
