SELECT receipt_no, stock_code, LEFT(title,24) AS title, receipt_date, revision FROM dart_disclosures ORDER BY receipt_no DESC LIMIT 3;
