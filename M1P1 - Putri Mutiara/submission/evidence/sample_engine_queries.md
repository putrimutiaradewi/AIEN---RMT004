# Sample NL-to-SQL validation questions

Run these questions in the supplied UI after configuring the Engine to use the local Gold database:

1. Berapa total net revenue dan jumlah order per hari?
2. Bandingkan net revenue dan ROAS setiap campaign berdasarkan channel.
3. Tampilkan 10 produk dengan unit terjual terbanyak beserta stockout flag.
4. Berapa refund rate dan return rate per hari?
5. Siapa customer dengan net revenue tertinggi dan berapa jumlah order-nya?

Expected SQL must read only `gold.*`. Compare query results with the corresponding Gold rows and the `ops.quality_checks` reconciliation record.
