-- Run after load test. No negative inventory or inconsistent reservations.
SELECT * FROM inventory WHERE available < 0;
SELECT o.id FROM orders o JOIN reservations r ON r.id=o.reservation_id WHERE o.status='CONFIRMED' AND r.status<>'CONFIRMED';
SELECT store_id,product_id,status,sum(qty) FROM reservations GROUP BY 1,2,3 ORDER BY 1,2,3;
