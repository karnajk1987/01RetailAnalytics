SELECT * FROM retail.control.table_metadata ORDER BY source, id;
SELECT * FROM retail.control.batch_lock ORDER BY source, id;
SELECT _source, _batch_id, count(*) AS records
FROM retail.bronze.customer GROUP BY _source, _batch_id ORDER BY _source, _batch_id;
SELECT _source, _batch_id, customer_id, first_name, last_name, email, city,
       loyalty_tier, loyalty_points, signup_date, updated_at, count(*) AS copies
FROM retail.bronze.customer
GROUP BY _source, _batch_id, customer_id, first_name, last_name, email, city,
         loyalty_tier, loyalty_points, signup_date, updated_at HAVING count(*)>1;
SELECT source, id, count(*) FROM retail.control.batch_lock
GROUP BY source, id HAVING count(*) <> 1;
SELECT source, id, table_name, count(*) FROM retail.control.table_metadata
GROUP BY source, id, table_name HAVING count(*) <> 1;
