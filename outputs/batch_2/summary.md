# Warehouse after batch 2

## Row counts

| relation | row_count |
| --- | --- |
| raw.cdc_orders | 9590 |
| raw.cdc_payments | 7050 |
| marts.orders | 3055 |
| marts.orders (deleted) | 13 |
| marts.payments | 3633 |
| marts.customers | 500 |
| marts.customer_history | 515 |
| marts.daily_revenue | 120 |

## daily_revenue vs Finance (orders created 2018-04-10 to 2018-04-16)

| finance_total | model_total |
| --- | --- |
| 95315.00 | 93556.00 |

| order_date | payment_method | finance_orders | model_orders | finance_amount | model_amount | amount_diff | status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2018-04-10 | bank_transfer | 73 | 73 | 2293.00 | 2293.00 | 0.00 | match |
| 2018-04-10 | coupon | 52 | 52 | 850.00 | 850.00 | 0.00 | match |
| 2018-04-10 | credit_card | 287 | 287 | 9567.00 | 9567.00 | 0.00 | match |
| 2018-04-10 | gift_card | 41 | 41 | 1218.00 | 1218.00 | 0.00 | match |
| 2018-04-11 | bank_transfer | 60 | 60 | 1820.00 | 1820.00 | 0.00 | match |
| 2018-04-11 | coupon | 54 | 54 | 913.00 | 913.00 | 0.00 | match |
| 2018-04-11 | credit_card | 296 | 296 | 9826.00 | 9826.00 | 0.00 | match |
| 2018-04-11 | gift_card | 45 | 45 | 1273.00 | 1273.00 | 0.00 | match |
| 2018-04-12 | bank_transfer | 54 | 54 | 1591.00 | 1591.00 | 0.00 | match |
| 2018-04-12 | coupon | 53 | 53 | 708.00 | 708.00 | 0.00 | match |
| 2018-04-12 | credit_card | 280 | 280 | 9020.00 | 9020.00 | 0.00 | match |
| 2018-04-12 | gift_card | 47 | 47 | 1638.00 | 1638.00 | 0.00 | match |
| 2018-04-13 | bank_transfer | 52 | 42 | 1592.00 | 1461.00 | -131.00 | DIFF |
| 2018-04-13 | coupon | 57 | 48 | 944.00 | 805.00 | -139.00 | DIFF |
| 2018-04-13 | credit_card | 279 | 240 | 9086.00 | 7862.00 | -1224.00 | DIFF |
| 2018-04-13 | gift_card | 40 | 30 | 1324.00 | 1059.00 | -265.00 | DIFF |
| 2018-04-14 | apple_pay | 68 | 68 | 2317.00 | 2317.00 | 0.00 | match |
| 2018-04-14 | bank_transfer | 67 | 67 | 1950.00 | 1950.00 | 0.00 | match |
| 2018-04-14 | coupon | 64 | 64 | 971.00 | 971.00 | 0.00 | match |
| 2018-04-14 | credit_card | 214 | 214 | 7259.00 | 7259.00 | 0.00 | match |
| 2018-04-14 | gift_card | 49 | 49 | 1696.00 | 1696.00 | 0.00 | match |
| 2018-04-15 | apple_pay | 89 | 89 | 2838.00 | 2838.00 | 0.00 | match |
| 2018-04-15 | bank_transfer | 49 | 49 | 1741.00 | 1741.00 | 0.00 | match |
| 2018-04-15 | coupon | 47 | 47 | 689.00 | 689.00 | 0.00 | match |
| 2018-04-15 | credit_card | 203 | 203 | 6919.00 | 6919.00 | 0.00 | match |
| 2018-04-15 | gift_card | 35 | 35 | 1155.00 | 1155.00 | 0.00 | match |
| 2018-04-16 | apple_pay | 63 | 63 | 1982.00 | 1982.00 | 0.00 | match |
| 2018-04-16 | bank_transfer | 75 | 75 | 2737.00 | 2737.00 | 0.00 | match |
| 2018-04-16 | coupon | 56 | 56 | 857.00 | 857.00 | 0.00 | match |
| 2018-04-16 | credit_card | 219 | 219 | 7326.00 | 7326.00 | 0.00 | match |
| 2018-04-16 | gift_card | 40 | 40 | 1215.00 | 1215.00 | 0.00 | match |
