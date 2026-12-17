{% docs cdc_event_table %}
Debezium change events for one app table, append-only. One row per change:
a full snapshot (`op = 'r'`) on 2018-04-09, then inserts, updates and deletes.
Columns other than the CDC metadata hold the row's values **after** the change,
and are empty for deletes except `id`.

Known delivery behaviour (verified in profiling):
- Events are redelivered: the same `event_id` can land twice, including across batches.
- Events arrive out of order: `lsn` can go backwards in landing order.
- `lsn` is only comparable per key, not as a global watermark.
{% enddocs %}

{% docs cdc_op %}
CDC operation: `r` = snapshot read, `c` = insert, `u` = update, `d` = delete.
{% enddocs %}

{% docs cdc_lsn %}
Position of the change in the database log. Higher = later, **for the same key**.
This is the only reliable ordering: `source_ts` of a delete can be earlier than the
update before it, and landing order is not change order.
{% enddocs %}
