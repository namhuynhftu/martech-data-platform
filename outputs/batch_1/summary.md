# Warehouse after batch 1

## Row counts

| relation | row_count |
| --- | --- |
| raw.cdc_orders | 3861 |
| raw.cdc_payments | 3948 |
| marts.orders | 1774 |
| marts.orders (deleted) | 9 |
| marts.payments | 2073 |
| marts.customers | 500 |
| marts.customer_history | 500 |
| marts.daily_revenue | 105 |

## daily_revenue vs Finance (orders created 2018-04-10 to 2018-04-16)

| finance_total | model_total |
| --- | --- |
| 95315.00 | 54535.00 |

| order_date | payment_method | finance_orders | model_orders | finance_amount | model_amount | amount_diff | status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2018-04-10 | bank_transfer | 73 | 76 | 2293.00 | 2365.00 | 72.00 | DIFF |
| 2018-04-10 | coupon | 52 | 57 | 850.00 | 955.00 | 105.00 | DIFF |
| 2018-04-10 | credit_card | 287 | 299 | 9567.00 | 9903.00 | 336.00 | DIFF |
| 2018-04-10 | gift_card | 41 | 45 | 1218.00 | 1373.00 | 155.00 | DIFF |
| 2018-04-11 | bank_transfer | 60 | 62 | 1820.00 | 1886.00 | 66.00 | DIFF |
| 2018-04-11 | coupon | 54 | 55 | 913.00 | 941.00 | 28.00 | DIFF |
| 2018-04-11 | credit_card | 296 | 312 | 9826.00 | 10373.00 | 547.00 | DIFF |
| 2018-04-11 | gift_card | 45 | 47 | 1273.00 | 1325.00 | 52.00 | DIFF |
| 2018-04-12 | bank_transfer | 54 | 61 | 1591.00 | 1810.00 | 219.00 | DIFF |
| 2018-04-12 | coupon | 53 | 55 | 708.00 | 736.00 | 28.00 | DIFF |
| 2018-04-12 | credit_card | 280 | 295 | 9020.00 | 9604.00 | 584.00 | DIFF |
| 2018-04-12 | gift_card | 47 | 46 | 1638.00 | 1614.00 | -24.00 | DIFF |
| 2018-04-13 | bank_transfer | 52 | 44 | 1592.00 | 1534.00 | -58.00 | DIFF |
| 2018-04-13 | coupon | 57 | 48 | 944.00 | 808.00 | -136.00 | DIFF |
| 2018-04-13 | credit_card | 279 | 250 | 9086.00 | 8249.00 | -837.00 | DIFF |
| 2018-04-13 | gift_card | 40 | 30 | 1324.00 | 1059.00 | -265.00 | DIFF |
| 2018-04-14 | apple_pay | 68 |  | 2317.00 |  | -2317.00 | DIFF |
| 2018-04-14 | bank_transfer | 67 |  | 1950.00 |  | -1950.00 | DIFF |
| 2018-04-14 | coupon | 64 |  | 971.00 |  | -971.00 | DIFF |
| 2018-04-14 | credit_card | 214 |  | 7259.00 |  | -7259.00 | DIFF |
| 2018-04-14 | gift_card | 49 |  | 1696.00 |  | -1696.00 | DIFF |
| 2018-04-15 | apple_pay | 89 |  | 2838.00 |  | -2838.00 | DIFF |
| 2018-04-15 | bank_transfer | 49 |  | 1741.00 |  | -1741.00 | DIFF |
| 2018-04-15 | coupon | 47 |  | 689.00 |  | -689.00 | DIFF |
| 2018-04-15 | credit_card | 203 |  | 6919.00 |  | -6919.00 | DIFF |
| 2018-04-15 | gift_card | 35 |  | 1155.00 |  | -1155.00 | DIFF |
| 2018-04-16 | apple_pay | 63 |  | 1982.00 |  | -1982.00 | DIFF |
| 2018-04-16 | bank_transfer | 75 |  | 2737.00 |  | -2737.00 | DIFF |
| 2018-04-16 | coupon | 56 |  | 857.00 |  | -857.00 | DIFF |
| 2018-04-16 | credit_card | 219 |  | 7326.00 |  | -7326.00 | DIFF |
| 2018-04-16 | gift_card | 40 |  | 1215.00 |  | -1215.00 | DIFF |
